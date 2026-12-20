//! Python synchronous and asynchronous physical PostgreSQL connection pool facades
//! (`vertebra.db.adapters.postgres._native.SyncPostgresPool`, `vertebra.db.adapters.postgres._native.AsyncPostgresPool`).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use pyo3::prelude::*;
use vertebra_db::py_async::{TaskAwaitable, block_on_db, spawn_rust_db_task_with_attr};

use crate::async_client::{AsyncPostgresClient, POSTGRES_COMPLETION_DRAINER_ATTR};
use crate::config::PostgresConfig;
use crate::cursor::{AsyncPostgresCursor, SyncPostgresCursor, cursor_interface_err};
use crate::errors::{PostgresError, postgres_error_to_py};
use crate::pool::{PooledConnection, PostgresPool, PostgresPoolOptions};
use crate::session::SessionHandle;
use crate::session::statements::PoolerMode;
use crate::sync_client::{
    SyncPostgresClient, build_validated_config, extract_cloud_auth_options,
    extract_iam_auth_options, extract_session_gucs, extract_strict_f64, extract_strict_i64,
    extract_strict_opt_i64,
};

fn validate_positive_duration(value: f64, field_name: &str) -> Result<Duration, PostgresError> {
    if !value.is_finite() || value <= 0.0 {
        return Err(PostgresError::Config(format!(
            "{field_name} must be a positive finite number of seconds, got {value}"
        )));
    }
    Duration::try_from_secs_f64(value)
        .map_err(|_| PostgresError::Config(format!("{field_name} out of Duration bounds: {value}")))
        .and_then(|d| {
            if d.is_zero() {
                Err(PostgresError::Config(format!(
                    "{field_name} must be greater than zero"
                )))
            } else {
                Ok(d)
            }
        })
}

fn validate_non_negative_usize(value: i64, field_name: &str) -> Result<usize, PostgresError> {
    if value < 0 {
        return Err(PostgresError::Config(format!(
            "{field_name} must be >= 0, got {value}"
        )));
    }
    usize::try_from(value)
        .map_err(|_| PostgresError::Config(format!("{field_name} overflowed usize: {value}")))
}

fn build_validated_pool_config_and_options(
    py: Python<'_>,
    user: String,
    database: String,
    host: &str,
    port: i64,
    password: Option<String>,
    unix_socket: Option<String>,
    sslmode: &str,
    tls_profile: &str,
    ca_pem: Option<Vec<u8>>,
    client_cert_pem: Option<Vec<u8>>,
    client_key_pem: Option<Vec<u8>>,
    server_name: Option<String>,
    channel_binding: &str,
    connect_timeout: f64,
    application_name: &str,
    session_gucs: Option<HashMap<String, String>>,
    keepalives: bool,
    keepalives_idle: Option<i64>,
    keepalives_interval: Option<i64>,
    keepalives_count: Option<i64>,
    cloud_sql_instance: Option<String>,
    cloud_sql_ip_type: &str,
    alloydb_instance_uri: Option<String>,
    alloydb_ip_type: &str,
    enable_iam_auth: bool,
    cloud_auth_options: Option<HashMap<String, String>>,
    iam_auth_options: Option<HashMap<String, String>>,
    pooler_mode: &str,
    protocol_level_pooler_cache: bool,
    statement_cache_size: i64,
    min_size: i64,
    max_size: i64,
    acquire_timeout: f64,
    reset_timeout: f64,
    close_timeout: f64,
) -> PyResult<(PostgresConfig, PostgresPoolOptions)> {
    let config = build_validated_config(
        py,
        user,
        database,
        host.to_string(),
        port,
        password,
        unix_socket,
        sslmode.to_string(),
        tls_profile.to_string(),
        ca_pem,
        client_cert_pem,
        client_key_pem,
        server_name,
        channel_binding.to_string(),
        connect_timeout,
        application_name.to_string(),
        session_gucs,
        keepalives,
        keepalives_idle,
        keepalives_interval,
        keepalives_count,
        cloud_sql_instance,
        cloud_sql_ip_type.to_string(),
        alloydb_instance_uri,
        alloydb_ip_type.to_string(),
        enable_iam_auth,
        cloud_auth_options,
        iam_auth_options,
    )?;

    let parsed_mode = PoolerMode::parse(pooler_mode).map_err(|e| postgres_error_to_py(py, e))?;
    let stmt_cache = validate_non_negative_usize(statement_cache_size, "statement_cache_size")
        .map_err(|e| postgres_error_to_py(py, e))?;
    let min_sz = validate_non_negative_usize(min_size, "min_size")
        .map_err(|e| postgres_error_to_py(py, e))?;
    if max_size < 1 {
        return Err(postgres_error_to_py(
            py,
            PostgresError::Config(format!("max_size must be >= 1, got {max_size}")),
        ));
    }
    let max_sz = validate_non_negative_usize(max_size, "max_size")
        .map_err(|e| postgres_error_to_py(py, e))?;

    let acq_dur = validate_positive_duration(acquire_timeout, "acquire_timeout")
        .map_err(|e| postgres_error_to_py(py, e))?;
    let rst_dur = validate_positive_duration(reset_timeout, "reset_timeout")
        .map_err(|e| postgres_error_to_py(py, e))?;
    let cls_dur = validate_positive_duration(close_timeout, "close_timeout")
        .map_err(|e| postgres_error_to_py(py, e))?;

    let options = PostgresPoolOptions {
        pooler_mode: parsed_mode,
        protocol_level_pooler_cache,
        statement_cache_size: stmt_cache,
        min_size: min_sz,
        max_size: max_sz,
        acquire_timeout: acq_dur,
        reset_timeout: rst_dur,
        close_timeout: cls_dur,
        max_idle_lifetime: None,
        max_lifetime: None,
    };
    options
        .validate()
        .map_err(|e| postgres_error_to_py(py, e))?;
    Ok((config, options))
}

/// Armed guard wrapping an acquired [`PooledConnection`] across async `DbOutcomeProducer` delivery.
///
/// If the Python `asyncio.Future` is cancelled before `DbCompletionDrainer` runs or `Py::new` fails,
/// dropping this guard drops the embedded [`PooledConnection`], immediately returning the lease to
/// [`PostgresPool`] on the Tokio runtime with zero leaked permits.
struct ArmedPooledLease {
    lease: Option<PooledConnection>,
}

impl ArmedPooledLease {
    const fn new(lease: PooledConnection) -> Self {
        Self { lease: Some(lease) }
    }

    fn take(&mut self) -> PooledConnection {
        self.lease.take().expect("ArmedPooledLease still armed")
    }
}

/// Synchronous physical PostgreSQL connection pool (`vertebra.db.adapters.postgres._native.SyncPostgresPool`).
#[pyclass(
    name = "SyncPostgresPool",
    module = "vertebra.db.adapters.postgres._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct SyncPostgresPool {
    pool: Arc<PostgresPool>,
}

impl SyncPostgresPool {
    /// Borrow the underlying [`PostgresPool`].
    pub const fn pool(&self) -> &Arc<PostgresPool> {
        &self.pool
    }
}

#[pymethods]
impl SyncPostgresPool {
    #[new]
    #[pyo3(signature = (
        *,
        user,
        database,
        host = "localhost",
        port = 5432,
        password = None,
        unix_socket = None,
        sslmode = "verify-full",
        tls_profile = "compatible",
        ca_pem = None,
        client_cert_pem = None,
        client_key_pem = None,
        server_name = None,
        channel_binding = "prefer",
        connect_timeout = 10.0,
        application_name = "vertebra",
        session_gucs = None,
        keepalives = true,
        keepalives_idle = None,
        keepalives_interval = None,
        keepalives_count = None,
        cloud_sql_instance = None,
        cloud_sql_ip_type = "PRIVATE",
        alloydb_instance_uri = None,
        alloydb_ip_type = "PRIVATE",
        enable_iam_auth = false,
        cloud_auth_options = None,
        iam_auth_options = None,
        pooler_mode = "direct",
        protocol_level_pooler_cache = false,
        statement_cache_size = 256,
        min_size = 1,
        max_size = 10,
        acquire_timeout = 30.0,
        reset_timeout = 10.0,
        close_timeout = 30.0
    ))]
    pub fn new(
        py: Python<'_>,
        user: String,
        database: String,
        host: &str,
        #[pyo3(from_py_with = extract_strict_i64)] port: i64,
        password: Option<String>,
        unix_socket: Option<String>,
        sslmode: &str,
        tls_profile: &str,
        ca_pem: Option<Vec<u8>>,
        client_cert_pem: Option<Vec<u8>>,
        client_key_pem: Option<Vec<u8>>,
        server_name: Option<String>,
        channel_binding: &str,
        #[pyo3(from_py_with = extract_strict_f64)] connect_timeout: f64,
        application_name: &str,
        #[pyo3(from_py_with = extract_session_gucs)] session_gucs: Option<HashMap<String, String>>,
        keepalives: bool,
        #[pyo3(from_py_with = extract_strict_opt_i64)] keepalives_idle: Option<i64>,
        #[pyo3(from_py_with = extract_strict_opt_i64)] keepalives_interval: Option<i64>,
        #[pyo3(from_py_with = extract_strict_opt_i64)] keepalives_count: Option<i64>,
        cloud_sql_instance: Option<String>,
        cloud_sql_ip_type: &str,
        alloydb_instance_uri: Option<String>,
        alloydb_ip_type: &str,
        enable_iam_auth: bool,
        #[pyo3(from_py_with = extract_cloud_auth_options)] cloud_auth_options: Option<
            HashMap<String, String>,
        >,
        #[pyo3(from_py_with = extract_iam_auth_options)] iam_auth_options: Option<
            HashMap<String, String>,
        >,
        pooler_mode: &str,
        protocol_level_pooler_cache: bool,
        #[pyo3(from_py_with = extract_strict_i64)] statement_cache_size: i64,
        #[pyo3(from_py_with = extract_strict_i64)] min_size: i64,
        #[pyo3(from_py_with = extract_strict_i64)] max_size: i64,
        #[pyo3(from_py_with = extract_strict_f64)] acquire_timeout: f64,
        #[pyo3(from_py_with = extract_strict_f64)] reset_timeout: f64,
        #[pyo3(from_py_with = extract_strict_f64)] close_timeout: f64,
    ) -> PyResult<Self> {
        let (config, options) = build_validated_pool_config_and_options(
            py,
            user,
            database,
            host,
            port,
            password,
            unix_socket,
            sslmode,
            tls_profile,
            ca_pem,
            client_cert_pem,
            client_key_pem,
            server_name,
            channel_binding,
            connect_timeout,
            application_name,
            session_gucs,
            keepalives,
            keepalives_idle,
            keepalives_interval,
            keepalives_count,
            cloud_sql_instance,
            cloud_sql_ip_type,
            alloydb_instance_uri,
            alloydb_ip_type,
            enable_iam_auth,
            cloud_auth_options,
            iam_auth_options,
            pooler_mode,
            protocol_level_pooler_cache,
            statement_cache_size,
            min_size,
            max_size,
            acquire_timeout,
            reset_timeout,
            close_timeout,
        )?;
        let pool = PostgresPool::new(config, options).map_err(|e| postgres_error_to_py(py, e))?;
        Ok(Self { pool })
    }

    /// Acquire a pooled physical session lease, returning a connected `SyncPostgresClient`.
    pub fn acquire(&self, py: Python<'_>) -> PyResult<SyncPostgresClient> {
        let pool = Arc::clone(&self.pool);
        let lease = py
            .detach(move || block_on_db(async move { pool.acquire().await }))
            .map_err(|e| postgres_error_to_py(py, e))?;
        Ok(SyncPostgresClient::from_session(Arc::new(
            SessionHandle::from_pooled(lease),
        )))
    }

    /// Create a synchronous PEP 249 cursor backed by this pool's one-shot path without I/O.
    #[pyo3(signature = (*, lazy_begin = false))]
    pub fn cursor(&self, py: Python<'_>, lazy_begin: bool) -> PyResult<SyncPostgresCursor> {
        if lazy_begin {
            return Err(cursor_interface_err(
                py,
                "a pool cursor has no session; lazy_begin needs a client cursor",
            ));
        }
        Ok(SyncPostgresCursor::from_pool(Arc::clone(&self.pool)))
    }

    /// Run one statement and return its rows and column names.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, json_decode_mode = Some("decode"), timeout = None, list_names = false),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, json_decode_mode='decode', timeout=None, list_names=False)"
    )]
    pub fn fetch_rows(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        parameter_oids: Option<&Bound<'_, PyAny>>,
        json_decode_mode: Option<&str>,
        timeout: Option<&Bound<'_, PyAny>>,
        list_names: bool,
    ) -> PyResult<Py<PyAny>> {
        let builder = crate::cursor::rows_builder_with_options(json_decode_mode, list_names)?;
        crate::cursor::run_single_call(
            py,
            crate::cursor::CursorSource::Pool(Arc::clone(self.pool())),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            builder,
        )
    }

    /// Encode all rows as a JSON response.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, status = 200, timeout = None),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, status=200, timeout=None)"
    )]
    pub fn fetch_json_bytes(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        parameter_oids: Option<&Bound<'_, PyAny>>,
        status: i64,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        crate::cursor::run_single_call(
            py,
            crate::cursor::CursorSource::Pool(Arc::clone(self.pool())),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::WireFetch::Json.with_status(status)?,
        )
    }

    /// Encode all rows as a MessagePack response.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, status = 200, timeout = None),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, status=200, timeout=None)"
    )]
    pub fn fetch_msgpack_bytes(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        parameter_oids: Option<&Bound<'_, PyAny>>,
        status: i64,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        crate::cursor::run_single_call(
            py,
            crate::cursor::CursorSource::Pool(Arc::clone(self.pool())),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::WireFetch::MsgPack.with_status(status)?,
        )
    }

    /// Return a single JSON value as a response, or None for no rows.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, status = 200, timeout = None),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, status=200, timeout=None)"
    )]
    pub fn fetch_raw_json_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        parameter_oids: Option<&Bound<'_, PyAny>>,
        status: i64,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        crate::cursor::run_single_call(
            py,
            crate::cursor::CursorSource::Pool(Arc::clone(self.pool())),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::WireFetch::RawJson.with_status(status)?,
        )
    }

    /// Hydrate the result into instances of the requested msgspec struct.
    #[pyo3(
        signature = (sql, params, schema_type, *, parameter_oids = None, json_decode_mode = Some("decode"), timeout = None, return_raw_on_mismatch = false),
        text_signature = "($self, sql, params, schema_type, *, parameter_oids=None, json_decode_mode='decode', timeout=None, return_raw_on_mismatch=False)"
    )]
    pub fn fetch_structs(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        schema_type: &Bound<'_, PyAny>,
        parameter_oids: Option<&Bound<'_, PyAny>>,
        json_decode_mode: Option<&str>,
        timeout: Option<&Bound<'_, PyAny>>,
        return_raw_on_mismatch: bool,
    ) -> PyResult<Py<PyAny>> {
        crate::cursor::run_single_call(
            py,
            crate::cursor::CursorSource::Pool(Arc::clone(self.pool())),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::struct_builder(schema_type, json_decode_mode, return_raw_on_mismatch)?,
        )
    }

    /// Run one statement and return one dictionary per row.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, timeout = None),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, timeout=None)"
    )]
    pub fn fetch_dicts(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        parameter_oids: Option<&Bound<'_, PyAny>>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        crate::cursor::run_single_call(
            py,
            crate::cursor::CursorSource::Pool(Arc::clone(self.pool())),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::row_dicts,
        )
    }

    /// Run one statement and return the first column of the first row.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, timeout = None),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, timeout=None)"
    )]
    pub fn fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        parameter_oids: Option<&Bound<'_, PyAny>>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        crate::cursor::run_single_call(
            py,
            crate::cursor::CursorSource::Pool(Arc::clone(self.pool())),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::first_value,
        )
    }

    /// Run one statement and return its row count and no last row id.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, timeout = None),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, timeout=None)"
    )]
    pub fn execute_dml(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        parameter_oids: Option<&Bound<'_, PyAny>>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        crate::cursor::run_single_call(
            py,
            crate::cursor::CursorSource::Pool(Arc::clone(self.pool())),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::dml_outcome,
        )
    }

    /// Drain and close the connection pool under configured `close_timeout`.
    pub fn close(&self, py: Python<'_>) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        let deadline = pool.options().close_timeout;
        py.detach(move || block_on_db(async move { pool.close(deadline).await }))
            .map_err(|e| postgres_error_to_py(py, e))
    }

    /// Compare candidate connection and preparation policy options against this pool without I/O.
    #[pyo3(signature = (
        *,
        user,
        database,
        host = "localhost",
        port = 5432,
        password = None,
        unix_socket = None,
        sslmode = "verify-full",
        tls_profile = "compatible",
        ca_pem = None,
        client_cert_pem = None,
        client_key_pem = None,
        server_name = None,
        channel_binding = "prefer",
        connect_timeout = 10.0,
        application_name = "vertebra",
        session_gucs = None,
        keepalives = true,
        keepalives_idle = None,
        keepalives_interval = None,
        keepalives_count = None,
        cloud_sql_instance = None,
        cloud_sql_ip_type = "PRIVATE",
        alloydb_instance_uri = None,
        alloydb_ip_type = "PRIVATE",
        enable_iam_auth = false,
        cloud_auth_options = None,
        iam_auth_options = None,
        pooler_mode = "direct",
        protocol_level_pooler_cache = false,
        statement_cache_size = 256,
        min_size = 1,
        max_size = 10,
        acquire_timeout = 30.0,
        reset_timeout = 10.0,
        close_timeout = 30.0
    ))]
    pub fn validate_configuration(
        &self,
        py: Python<'_>,
        user: String,
        database: String,
        host: &str,
        #[pyo3(from_py_with = extract_strict_i64)] port: i64,
        password: Option<String>,
        unix_socket: Option<String>,
        sslmode: &str,
        tls_profile: &str,
        ca_pem: Option<Vec<u8>>,
        client_cert_pem: Option<Vec<u8>>,
        client_key_pem: Option<Vec<u8>>,
        server_name: Option<String>,
        channel_binding: &str,
        #[pyo3(from_py_with = extract_strict_f64)] connect_timeout: f64,
        application_name: &str,
        #[pyo3(from_py_with = extract_session_gucs)] session_gucs: Option<HashMap<String, String>>,
        keepalives: bool,
        #[pyo3(from_py_with = extract_strict_opt_i64)] keepalives_idle: Option<i64>,
        #[pyo3(from_py_with = extract_strict_opt_i64)] keepalives_interval: Option<i64>,
        #[pyo3(from_py_with = extract_strict_opt_i64)] keepalives_count: Option<i64>,
        cloud_sql_instance: Option<String>,
        cloud_sql_ip_type: &str,
        alloydb_instance_uri: Option<String>,
        alloydb_ip_type: &str,
        enable_iam_auth: bool,
        #[pyo3(from_py_with = extract_cloud_auth_options)] cloud_auth_options: Option<
            HashMap<String, String>,
        >,
        #[pyo3(from_py_with = extract_iam_auth_options)] iam_auth_options: Option<
            HashMap<String, String>,
        >,
        pooler_mode: &str,
        protocol_level_pooler_cache: bool,
        #[pyo3(from_py_with = extract_strict_i64)] statement_cache_size: i64,
        #[pyo3(from_py_with = extract_strict_i64)] min_size: i64,
        #[pyo3(from_py_with = extract_strict_i64)] max_size: i64,
        #[pyo3(from_py_with = extract_strict_f64)] acquire_timeout: f64,
        #[pyo3(from_py_with = extract_strict_f64)] reset_timeout: f64,
        #[pyo3(from_py_with = extract_strict_f64)] close_timeout: f64,
    ) -> PyResult<()> {
        let (config, options) = build_validated_pool_config_and_options(
            py,
            user,
            database,
            host,
            port,
            password,
            unix_socket,
            sslmode,
            tls_profile,
            ca_pem,
            client_cert_pem,
            client_key_pem,
            server_name,
            channel_binding,
            connect_timeout,
            application_name,
            session_gucs,
            keepalives,
            keepalives_idle,
            keepalives_interval,
            keepalives_count,
            cloud_sql_instance,
            cloud_sql_ip_type,
            alloydb_instance_uri,
            alloydb_ip_type,
            enable_iam_auth,
            cloud_auth_options,
            iam_auth_options,
            pooler_mode,
            protocol_level_pooler_cache,
            statement_cache_size,
            min_size,
            max_size,
            acquire_timeout,
            reset_timeout,
            close_timeout,
        )?;
        self.pool
            .validate_configuration(&config, &options)
            .map_err(|e| postgres_error_to_py(py, e))
    }

    #[getter]
    pub fn closed(&self) -> bool {
        self.pool.is_closed()
    }

    fn __repr__(&self) -> String {
        let cfg = self.pool.config();
        let opts = self.pool.options();
        format!(
            "SyncPostgresPool(host={:?}, port={}, database={:?}, user={:?}, max_size={}, closed={})",
            cfg.host,
            cfg.port,
            cfg.database,
            cfg.user,
            opts.max_size,
            self.pool.is_closed()
        )
    }
}

/// Asynchronous physical PostgreSQL connection pool (`vertebra.db.adapters.postgres._native.AsyncPostgresPool`).
#[pyclass(
    name = "AsyncPostgresPool",
    module = "vertebra.db.adapters.postgres._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct AsyncPostgresPool {
    pool: Arc<PostgresPool>,
}

impl AsyncPostgresPool {
    /// Borrow the underlying [`PostgresPool`].
    pub const fn pool(&self) -> &Arc<PostgresPool> {
        &self.pool
    }
}

#[pymethods]
impl AsyncPostgresPool {
    #[new]
    #[pyo3(signature = (
        *,
        user,
        database,
        host = "localhost",
        port = 5432,
        password = None,
        unix_socket = None,
        sslmode = "verify-full",
        tls_profile = "compatible",
        ca_pem = None,
        client_cert_pem = None,
        client_key_pem = None,
        server_name = None,
        channel_binding = "prefer",
        connect_timeout = 10.0,
        application_name = "vertebra",
        session_gucs = None,
        keepalives = true,
        keepalives_idle = None,
        keepalives_interval = None,
        keepalives_count = None,
        cloud_sql_instance = None,
        cloud_sql_ip_type = "PRIVATE",
        alloydb_instance_uri = None,
        alloydb_ip_type = "PRIVATE",
        enable_iam_auth = false,
        cloud_auth_options = None,
        iam_auth_options = None,
        pooler_mode = "direct",
        protocol_level_pooler_cache = false,
        statement_cache_size = 256,
        min_size = 1,
        max_size = 10,
        acquire_timeout = 30.0,
        reset_timeout = 10.0,
        close_timeout = 30.0
    ))]
    pub fn new(
        py: Python<'_>,
        user: String,
        database: String,
        host: &str,
        #[pyo3(from_py_with = extract_strict_i64)] port: i64,
        password: Option<String>,
        unix_socket: Option<String>,
        sslmode: &str,
        tls_profile: &str,
        ca_pem: Option<Vec<u8>>,
        client_cert_pem: Option<Vec<u8>>,
        client_key_pem: Option<Vec<u8>>,
        server_name: Option<String>,
        channel_binding: &str,
        #[pyo3(from_py_with = extract_strict_f64)] connect_timeout: f64,
        application_name: &str,
        #[pyo3(from_py_with = extract_session_gucs)] session_gucs: Option<HashMap<String, String>>,
        keepalives: bool,
        #[pyo3(from_py_with = extract_strict_opt_i64)] keepalives_idle: Option<i64>,
        #[pyo3(from_py_with = extract_strict_opt_i64)] keepalives_interval: Option<i64>,
        #[pyo3(from_py_with = extract_strict_opt_i64)] keepalives_count: Option<i64>,
        cloud_sql_instance: Option<String>,
        cloud_sql_ip_type: &str,
        alloydb_instance_uri: Option<String>,
        alloydb_ip_type: &str,
        enable_iam_auth: bool,
        #[pyo3(from_py_with = extract_cloud_auth_options)] cloud_auth_options: Option<
            HashMap<String, String>,
        >,
        #[pyo3(from_py_with = extract_iam_auth_options)] iam_auth_options: Option<
            HashMap<String, String>,
        >,
        pooler_mode: &str,
        protocol_level_pooler_cache: bool,
        #[pyo3(from_py_with = extract_strict_i64)] statement_cache_size: i64,
        #[pyo3(from_py_with = extract_strict_i64)] min_size: i64,
        #[pyo3(from_py_with = extract_strict_i64)] max_size: i64,
        #[pyo3(from_py_with = extract_strict_f64)] acquire_timeout: f64,
        #[pyo3(from_py_with = extract_strict_f64)] reset_timeout: f64,
        #[pyo3(from_py_with = extract_strict_f64)] close_timeout: f64,
    ) -> PyResult<Self> {
        let (config, options) = build_validated_pool_config_and_options(
            py,
            user,
            database,
            host,
            port,
            password,
            unix_socket,
            sslmode,
            tls_profile,
            ca_pem,
            client_cert_pem,
            client_key_pem,
            server_name,
            channel_binding,
            connect_timeout,
            application_name,
            session_gucs,
            keepalives,
            keepalives_idle,
            keepalives_interval,
            keepalives_count,
            cloud_sql_instance,
            cloud_sql_ip_type,
            alloydb_instance_uri,
            alloydb_ip_type,
            enable_iam_auth,
            cloud_auth_options,
            iam_auth_options,
            pooler_mode,
            protocol_level_pooler_cache,
            statement_cache_size,
            min_size,
            max_size,
            acquire_timeout,
            reset_timeout,
            close_timeout,
        )?;
        let pool = PostgresPool::new(config, options).map_err(|e| postgres_error_to_py(py, e))?;
        Ok(Self { pool })
    }

    /// Acquire a pooled physical session lease asynchronously, recovering the lease safely on cancelled `Future`s.
    pub fn acquire(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let pool = Arc::clone(&self.pool);
        spawn_rust_db_task_with_attr(
            py,
            async move { pool.acquire().await.map(ArmedPooledLease::new) },
            |py, mut armed| {
                let lease = armed.take();
                let client =
                    AsyncPostgresClient::from_session(Arc::new(SessionHandle::from_pooled(lease)));
                Ok(Py::new(py, client)?.into_any())
            },
            postgres_error_to_py,
            POSTGRES_COMPLETION_DRAINER_ATTR,
        )
    }

    /// Create an asynchronous PEP 249 cursor backed by this pool's one-shot path without I/O.
    #[pyo3(signature = (*, lazy_begin = false))]
    pub fn cursor(&self, py: Python<'_>, lazy_begin: bool) -> PyResult<AsyncPostgresCursor> {
        if lazy_begin {
            return Err(cursor_interface_err(
                py,
                "a pool cursor has no session; lazy_begin needs a client cursor",
            ));
        }
        Ok(AsyncPostgresCursor::from_pool(Arc::clone(&self.pool)))
    }

    /// Run one statement asynchronously and return its rows and column names.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, json_decode_mode = Some("decode"), timeout = None, list_names = false),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, json_decode_mode='decode', timeout=None, list_names=False)"
    )]
    pub fn fetch_rows<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
        parameter_oids: Option<&Bound<'py, PyAny>>,
        json_decode_mode: Option<&str>,
        timeout: Option<&Bound<'py, PyAny>>,
        list_names: bool,
    ) -> PyResult<Py<PyAny>> {
        let builder = crate::cursor::rows_builder_with_options(json_decode_mode, list_names)?;
        crate::cursor::spawn_pool_single_call(
            py,
            Arc::clone(self.pool()),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            builder,
        )
    }

    /// Encode all rows as a JSON response.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, status = 200, timeout = None),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, status=200, timeout=None)"
    )]
    pub fn fetch_json_bytes<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
        parameter_oids: Option<&Bound<'py, PyAny>>,
        status: i64,
        timeout: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        crate::cursor::spawn_single_call(
            py,
            crate::cursor::CursorSource::Pool(Arc::clone(self.pool())),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::WireFetch::Json.with_status(status)?,
        )
    }

    /// Encode all rows as a MessagePack response.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, status = 200, timeout = None),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, status=200, timeout=None)"
    )]
    pub fn fetch_msgpack_bytes<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
        parameter_oids: Option<&Bound<'py, PyAny>>,
        status: i64,
        timeout: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        crate::cursor::spawn_single_call(
            py,
            crate::cursor::CursorSource::Pool(Arc::clone(self.pool())),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::WireFetch::MsgPack.with_status(status)?,
        )
    }

    /// Return a single JSON value as a response, or None for no rows.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, status = 200, timeout = None),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, status=200, timeout=None)"
    )]
    pub fn fetch_raw_json_value<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
        parameter_oids: Option<&Bound<'py, PyAny>>,
        status: i64,
        timeout: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        crate::cursor::spawn_single_call(
            py,
            crate::cursor::CursorSource::Pool(Arc::clone(self.pool())),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::WireFetch::RawJson.with_status(status)?,
        )
    }

    /// Hydrate the result into instances of the requested msgspec struct.
    #[pyo3(
        signature = (sql, params, schema_type, *, parameter_oids = None, json_decode_mode = Some("decode"), timeout = None, return_raw_on_mismatch = false),
        text_signature = "($self, sql, params, schema_type, *, parameter_oids=None, json_decode_mode='decode', timeout=None, return_raw_on_mismatch=False)"
    )]
    pub fn fetch_structs<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
        schema_type: &Bound<'_, PyAny>,
        parameter_oids: Option<&Bound<'py, PyAny>>,
        json_decode_mode: Option<&str>,
        timeout: Option<&Bound<'py, PyAny>>,
        return_raw_on_mismatch: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        crate::cursor::spawn_single_call(
            py,
            crate::cursor::CursorSource::Pool(Arc::clone(self.pool())),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::struct_builder(schema_type, json_decode_mode, return_raw_on_mismatch)?,
        )
    }

    /// Run one statement asynchronously and return one dictionary per row.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, timeout = None),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, timeout=None)"
    )]
    pub fn fetch_dicts<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
        parameter_oids: Option<&Bound<'py, PyAny>>,
        timeout: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        crate::cursor::spawn_pool_single_call(
            py,
            Arc::clone(self.pool()),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::row_dicts,
        )
    }

    /// Run one statement asynchronously and return the first column of the first row.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, timeout = None),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, timeout=None)"
    )]
    pub fn fetch_value<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
        parameter_oids: Option<&Bound<'py, PyAny>>,
        timeout: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        crate::cursor::spawn_pool_single_call(
            py,
            Arc::clone(self.pool()),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::first_value,
        )
    }

    /// Run one statement asynchronously and return its row count and no last row id.
    #[pyo3(
        signature = (sql, params = None, *, parameter_oids = None, timeout = None),
        text_signature = "($self, sql, params=(), *, parameter_oids=None, timeout=None)"
    )]
    pub fn execute_dml<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
        parameter_oids: Option<&Bound<'py, PyAny>>,
        timeout: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        crate::cursor::spawn_pool_single_call(
            py,
            Arc::clone(self.pool()),
            "cannot run a statement on a closed pool",
            sql,
            params,
            parameter_oids,
            timeout,
            crate::cursor::dml_outcome,
        )
    }

    /// Drain and close the connection pool asynchronously under configured `close_timeout`.
    pub fn close(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let pool = Arc::clone(&self.pool);
        let deadline = pool.options().close_timeout;
        spawn_rust_db_task_with_attr(
            py,
            async move { pool.close(deadline).await },
            |py, ()| Ok(py.None()),
            postgres_error_to_py,
            POSTGRES_COMPLETION_DRAINER_ATTR,
        )
    }

    /// Compare candidate connection and preparation policy options against this pool without I/O.
    #[pyo3(signature = (
        *,
        user,
        database,
        host = "localhost",
        port = 5432,
        password = None,
        unix_socket = None,
        sslmode = "verify-full",
        tls_profile = "compatible",
        ca_pem = None,
        client_cert_pem = None,
        client_key_pem = None,
        server_name = None,
        channel_binding = "prefer",
        connect_timeout = 10.0,
        application_name = "vertebra",
        session_gucs = None,
        keepalives = true,
        keepalives_idle = None,
        keepalives_interval = None,
        keepalives_count = None,
        cloud_sql_instance = None,
        cloud_sql_ip_type = "PRIVATE",
        alloydb_instance_uri = None,
        alloydb_ip_type = "PRIVATE",
        enable_iam_auth = false,
        cloud_auth_options = None,
        iam_auth_options = None,
        pooler_mode = "direct",
        protocol_level_pooler_cache = false,
        statement_cache_size = 256,
        min_size = 1,
        max_size = 10,
        acquire_timeout = 30.0,
        reset_timeout = 10.0,
        close_timeout = 30.0
    ))]
    pub fn validate_configuration(
        &self,
        py: Python<'_>,
        user: String,
        database: String,
        host: &str,
        #[pyo3(from_py_with = extract_strict_i64)] port: i64,
        password: Option<String>,
        unix_socket: Option<String>,
        sslmode: &str,
        tls_profile: &str,
        ca_pem: Option<Vec<u8>>,
        client_cert_pem: Option<Vec<u8>>,
        client_key_pem: Option<Vec<u8>>,
        server_name: Option<String>,
        channel_binding: &str,
        #[pyo3(from_py_with = extract_strict_f64)] connect_timeout: f64,
        application_name: &str,
        #[pyo3(from_py_with = extract_session_gucs)] session_gucs: Option<HashMap<String, String>>,
        keepalives: bool,
        #[pyo3(from_py_with = extract_strict_opt_i64)] keepalives_idle: Option<i64>,
        #[pyo3(from_py_with = extract_strict_opt_i64)] keepalives_interval: Option<i64>,
        #[pyo3(from_py_with = extract_strict_opt_i64)] keepalives_count: Option<i64>,
        cloud_sql_instance: Option<String>,
        cloud_sql_ip_type: &str,
        alloydb_instance_uri: Option<String>,
        alloydb_ip_type: &str,
        enable_iam_auth: bool,
        #[pyo3(from_py_with = extract_cloud_auth_options)] cloud_auth_options: Option<
            HashMap<String, String>,
        >,
        #[pyo3(from_py_with = extract_iam_auth_options)] iam_auth_options: Option<
            HashMap<String, String>,
        >,
        pooler_mode: &str,
        protocol_level_pooler_cache: bool,
        #[pyo3(from_py_with = extract_strict_i64)] statement_cache_size: i64,
        #[pyo3(from_py_with = extract_strict_i64)] min_size: i64,
        #[pyo3(from_py_with = extract_strict_i64)] max_size: i64,
        #[pyo3(from_py_with = extract_strict_f64)] acquire_timeout: f64,
        #[pyo3(from_py_with = extract_strict_f64)] reset_timeout: f64,
        #[pyo3(from_py_with = extract_strict_f64)] close_timeout: f64,
    ) -> PyResult<()> {
        let (config, options) = build_validated_pool_config_and_options(
            py,
            user,
            database,
            host,
            port,
            password,
            unix_socket,
            sslmode,
            tls_profile,
            ca_pem,
            client_cert_pem,
            client_key_pem,
            server_name,
            channel_binding,
            connect_timeout,
            application_name,
            session_gucs,
            keepalives,
            keepalives_idle,
            keepalives_interval,
            keepalives_count,
            cloud_sql_instance,
            cloud_sql_ip_type,
            alloydb_instance_uri,
            alloydb_ip_type,
            enable_iam_auth,
            cloud_auth_options,
            iam_auth_options,
            pooler_mode,
            protocol_level_pooler_cache,
            statement_cache_size,
            min_size,
            max_size,
            acquire_timeout,
            reset_timeout,
            close_timeout,
        )?;
        self.pool
            .validate_configuration(&config, &options)
            .map_err(|e| postgres_error_to_py(py, e))
    }

    #[getter]
    pub fn closed(&self) -> bool {
        self.pool.is_closed()
    }

    fn __repr__(&self) -> String {
        let cfg = self.pool.config();
        let opts = self.pool.options();
        format!(
            "AsyncPostgresPool(host={:?}, port={}, database={:?}, user={:?}, max_size={}, closed={})",
            cfg.host,
            cfg.port,
            cfg.database,
            cfg.user,
            opts.max_size,
            self.pool.is_closed()
        )
    }
}

/// Register `SyncPostgresPool` and `AsyncPostgresPool` on the `vertebra.db.adapters.postgres._native` module.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncPostgresPool>()?;
    m.add_class::<AsyncPostgresPool>()?;
    Ok(())
}
