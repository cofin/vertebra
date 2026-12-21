//! PyO3 client bindings for `vertebra.db.adapters.mssql._native`.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString};
use vertebra_db::arrow_ffi::{ArrowFfiInput, try_extract_arrow_ffi};
pub(crate) use vertebra_db::py_async::run_sync_with_completion_queue;
use vertebra_db::py_async::{
    TaskAwaitable, WireResult, construct_py_arrow_cursor, raw_status, spawn_rust_db_task_with_attr,
};
use vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer};
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, WireOutputFormat, WireQuery, encode_rows,
    validate_json, write_json_cell,
};
use vertebra_db::{AuthType, CloudSqlInstanceUri, IpType, LeaseGuard, TlsProfile};

use crate::MSSQL_COMPLETION_DRAINER_ATTR;
use crate::browser::validate_instance_name;
use crate::client::MssqlClient;
use crate::codecs::{MssqlCellValue, MssqlQueryResult};
use crate::config::{
    MssqlClientConfig, MssqlCloudSqlConfig, MssqlEncryptionMode, split_host_instance,
};
use crate::cursor;
use crate::errors::{MssqlError, mssql_error_to_py};
use crate::params::{prepare_many_sql_and_params, prepare_sql_and_params};

enum ArrowIngestSource {
    FfiStream(ArrowFfiInput),
    IpcBytes(Vec<u8>),
    ShmName(String),
}

struct MssqlResultWireEncoder<'a> {
    result: &'a MssqlQueryResult,
}

impl MssqlResultWireEncoder<'_> {
    fn encode_row_with<S: WireCellSink + ?Sized>(
        &self,
        row_idx: usize,
        sink: &mut S,
    ) -> Result<(), String> {
        for (idx, cell) in self.result.rows[row_idx].iter().enumerate() {
            emit_mssql_cell(cell, |wc| sink.write_cell(idx, wc))?;
        }
        Ok(())
    }
}

impl RowWireEncoder for MssqlResultWireEncoder<'_> {
    fn column_names(&self) -> &[String] {
        &[]
    }

    fn column_count(&self) -> usize {
        self.result.columns.len()
    }

    fn column_name(&self, idx: usize) -> &str {
        self.result.columns[idx].name.as_str()
    }

    fn row_count(&self) -> usize {
        self.result.rows.len()
    }

    fn encode_row(&self, row_idx: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
        self.encode_row_with(row_idx, sink)
    }

    fn encode_row_into<S: WireCellSink>(&self, row_idx: usize, sink: &mut S) -> Result<(), String> {
        self.encode_row_with(row_idx, sink)
    }
}

fn emit_mssql_cell(
    cell: &MssqlCellValue,
    write: impl FnOnce(WireCell<'_>) -> Result<(), String>,
) -> Result<(), String> {
    let text;
    let wc = match cell {
        MssqlCellValue::Null => WireCell::Null,
        MssqlCellValue::Bool(b) => WireCell::Bool(*b),
        MssqlCellValue::Int64(v) => WireCell::I64(*v),
        MssqlCellValue::Float64(v) => WireCell::F64(*v),
        MssqlCellValue::String(s) | MssqlCellValue::Xml(s) => WireCell::Str(s),
        MssqlCellValue::Bytes(b) => WireCell::Bytes(b),
        MssqlCellValue::Decimal(n) => {
            text = n.to_string();
            WireCell::DecimalStr(&text)
        }
        MssqlCellValue::Uuid(u) => WireCell::Uuid(*u.as_bytes()),
        MssqlCellValue::Date(d) => {
            text = d.format("%Y-%m-%d").to_string();
            WireCell::DateIso(&text)
        }
        MssqlCellValue::Time(t) => {
            text = t.format("%H:%M:%S%.f").to_string();
            WireCell::DateIso(&text)
        }
        MssqlCellValue::DateTime(dt) => {
            text = dt.format("%Y-%m-%dT%H:%M:%S%.f").to_string();
            WireCell::DateIso(&text)
        }
        MssqlCellValue::DateTimeOffset(dto) => {
            text = dto.to_rfc3339();
            WireCell::DateIso(&text)
        }
    };
    write(wc)
}

fn extract_mssql_raw_json_value(result: &MssqlQueryResult) -> Result<Option<Vec<u8>>, String> {
    if result.rows.is_empty() {
        return Ok(None);
    }
    if result.columns.len() != 1 || result.rows.len() > 1 {
        return Err("Expected one column and at most one row for a JSON value".to_owned());
    }
    let Some(cell) = result.rows[0].first() else {
        return Err("Expected one JSON column".to_owned());
    };
    let data = match cell {
        MssqlCellValue::String(s) => {
            validate_json(s.as_bytes())?;
            s.as_bytes().to_vec()
        }
        other => {
            let mut out = Vec::new();
            emit_mssql_cell(other, |c| write_json_cell(&mut out, c))?;
            out
        }
    };
    Ok(Some(data))
}

fn encode_mssql_wire(result: &MssqlQueryResult, query: WireQuery) -> WireResult {
    let row_count = if result.columns.is_empty() {
        result.rows_affected
    } else {
        result.rows.len() as u64
    };
    let encoder = MssqlResultWireEncoder { result };
    let (format, payload) = match query {
        WireQuery::Rows(format) => (format, encode_rows(&encoder, format).map(Some)),
        WireQuery::JsonValue => (
            WireOutputFormat::JsonBytes,
            extract_mssql_raw_json_value(result),
        ),
    };
    WireResult {
        payload,
        format,
        row_count,
    }
}

fn extract_arrow_ingest_source(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
) -> Result<ArrowIngestSource, MssqlError> {
    if let Some(ffi_input) =
        try_extract_arrow_ffi(py, source).map_err(|e| MssqlError::data(e.to_string()))?
    {
        return Ok(ArrowIngestSource::FfiStream(ffi_input));
    }
    if let Some(bytes) = copy_bytes_like(source) {
        return Ok(ArrowIngestSource::IpcBytes(bytes));
    }
    if let Ok(s) = source.cast::<PyString>() {
        let name = s.to_str().map_err(|e| MssqlError::data(e.to_string()))?;
        return Ok(ArrowIngestSource::ShmName(name.to_string()));
    }
    if let Some(bytes) =
        copy_contiguous_buffer(source).map_err(|e| MssqlError::data(e.to_string()))?
    {
        return Ok(ArrowIngestSource::IpcBytes(bytes));
    }
    if let Ok(ipc_obj) = source.call_method0("to_ipc_bytes")
        && let Ok(b) = ipc_obj.cast::<PyBytes>()
    {
        return Ok(ArrowIngestSource::IpcBytes(b.as_bytes().to_vec()));
    }
    if let Ok(shm_attr) = source.getattr("shm_name")
        && let Ok(shm_str) = shm_attr.extract::<String>()
        && !shm_str.is_empty()
    {
        return Ok(ArrowIngestSource::ShmName(shm_str));
    }
    Err(MssqlError::programming(
        "load_from_arrow source must implement __arrow_c_stream__ / __arrow_c_array__, be an ArrowCursor, Arrow IPC bytes, or a VTBARROW shared-memory segment name",
    ))
}

fn build_mssql_config(
    dsn: Option<&str>,
    host: Option<String>,
    port: Option<i64>,
    instance_name: Option<String>,
    database: Option<String>,
    user: Option<String>,
    password: Option<String>,
    application_name: Option<String>,
    encryption: Option<&str>,
    trust_server_certificate: Option<bool>,
    tls_profile: Option<&str>,
    ca_pem: Option<Vec<u8>>,
    client_cert_pem: Option<Vec<u8>>,
    client_key_pem: Option<Vec<u8>>,
    server_name: Option<String>,
    connect_timeout_ms: Option<u64>,
    query_timeout_ms: Option<u64>,
    pool_size: u32,
    max_overflow: u32,
    statement_cache_capacity: u32,
    read_only_intent: bool,
    cloudsql_instance: Option<String>,
    cloudsql_ip_type: &str,
    cloudsql_auth_type: &str,
    cloudsql_proxy_addr: Option<String>,
    aad_token: Option<String>,
) -> Result<MssqlClientConfig, MssqlError> {
    let (mut cfg, dsn_has_explicit_port) = match dsn {
        Some(raw) if !raw.trim().is_empty() => {
            MssqlClientConfig::parse_dsn_with_explicit_port(raw)?
        }
        _ => (MssqlClientConfig::default(), false),
    };

    if let Some(raw_host) = host {
        if raw_host.trim().is_empty() {
            return Err(MssqlError::config("MSSQL host must not be empty"));
        }
        let (parsed_host, host_instance) = split_host_instance(&raw_host)?;
        if parsed_host.trim().is_empty() {
            return Err(MssqlError::config("MSSQL host must not be empty"));
        }
        cfg.host = parsed_host;
        if let Some(inst) = host_instance {
            if let Some(ref existing) = cfg.instance_name
                && !existing.eq_ignore_ascii_case(&inst)
            {
                return Err(MssqlError::config(format!(
                    "conflicting MSSQL instance names `{existing}` and `{inst}`"
                )));
            }
            cfg.instance_name = Some(inst);
        }
    }
    if let Some(inst) = instance_name {
        let valid = validate_instance_name(&inst)?;
        if let Some(ref existing) = cfg.instance_name
            && !existing.eq_ignore_ascii_case(&valid)
        {
            return Err(MssqlError::config(format!(
                "conflicting MSSQL instance names `{existing}` and `{valid}`"
            )));
        }
        cfg.instance_name = Some(valid);
    }
    if let Some(p) = port {
        let parsed_port = u16::try_from(p).ok().filter(|v| *v >= 1).ok_or_else(|| {
            MssqlError::config(format!(
                "MSSQL TCP port `{p}` is out of bounds; expected 1..=65535"
            ))
        })?;
        cfg.port = Some(parsed_port);
    } else if !dsn_has_explicit_port && cfg.instance_name.is_some() {
        cfg.port = None;
    }
    if let Some(db) = database.filter(|s| !s.trim().is_empty()) {
        cfg.database = db;
    }
    if let Some(u) = user.filter(|s| !s.trim().is_empty()) {
        cfg.user = u;
    }
    if let Some(pw) = password {
        cfg.password = pw;
    }
    if let Some(tok) = aad_token {
        cfg.aad_token = Some(tok);
    }
    if let Some(app) = application_name.filter(|s| !s.trim().is_empty()) {
        cfg.application_name = app;
    }
    if let Some(enc) = encryption.filter(|s| !s.trim().is_empty()) {
        cfg.encryption = MssqlEncryptionMode::parse(enc)?;
    }
    if let Some(trust) = trust_server_certificate {
        cfg.trust_server_certificate = trust;
    }
    if let Some(profile) = tls_profile.filter(|s| !s.trim().is_empty())
        && TlsProfile::parse(profile).map_err(|e| MssqlError::config(e.to_string()))?
            == TlsProfile::Strict
    {
        cfg.tls_profile = TlsProfile::Strict;
    }
    if ca_pem.is_some() {
        cfg.ca_pem = ca_pem;
    }
    if client_cert_pem.is_some() {
        cfg.client_cert_pem = client_cert_pem;
    }
    if client_key_pem.is_some() {
        cfg.client_key_pem = client_key_pem;
    }
    if let Some(sni) = server_name.filter(|s| !s.trim().is_empty()) {
        cfg.server_name = Some(sni);
    }
    if let Some(ms) = connect_timeout_ms {
        cfg.connect_timeout = Duration::from_millis(ms.max(1));
    }
    if let Some(ms) = query_timeout_ms {
        cfg.query_timeout = Duration::from_millis(ms.max(1));
    }
    cfg.pool_size = pool_size.max(1);
    cfg.max_overflow = max_overflow;
    cfg.statement_cache_capacity = statement_cache_capacity;
    if read_only_intent {
        cfg.read_only_intent = true;
    }

    if let Some(inst_str) = cloudsql_instance.filter(|s| !s.trim().is_empty()) {
        let uri = CloudSqlInstanceUri::parse(&inst_str).map_err(MssqlError::config)?;
        let ip_type = IpType::parse(cloudsql_ip_type).map_err(MssqlError::config)?;
        let auth_type = AuthType::parse(cloudsql_auth_type);
        let proxy_addr = match cloudsql_proxy_addr.filter(|s| !s.trim().is_empty()) {
            Some(raw_addr) => Some(raw_addr.parse::<SocketAddr>().map_err(|e| {
                MssqlError::config(format!("invalid cloudsql_proxy_addr `{raw_addr}`: {e}"))
            })?),
            None => None,
        };
        cfg.cloudsql = Some(MssqlCloudSqlConfig {
            instance_uri: uri,
            ip_type,
            auth_type,
            proxy_addr,
            server_ca_pem: cfg.ca_pem.clone(),
            client_cert_pem: cfg.client_cert_pem.clone(),
            client_key_pem: cfg.client_key_pem.clone(),
        });
    }

    cfg.validate()?;
    Ok(cfg)
}

fn lease_stats_to_py(py: Python<'_>, client: &MssqlClient) -> PyResult<Py<PyAny>> {
    let st = client.broker().lease_stats();
    let dict = PyDict::new(py);
    dict.set_item("pool_size", st.pool_size)?;
    dict.set_item("max_overflow", st.max_overflow)?;
    dict.set_item("active_leases", st.active_leases)?;
    dict.set_item("primary_in_use", st.primary_in_use)?;
    dict.set_item("overflow_in_use", st.overflow_in_use)?;
    dict.set_item("waiting_threads", st.waiting_threads)?;
    dict.set_item("total_acquired", st.total_acquired)?;
    dict.set_item("total_released", st.total_released)?;
    dict.set_item("total_expired", st.total_expired)?;
    dict.set_item("total_timeouts", st.total_timeouts)?;
    dict.set_item("total_reclaimed", st.total_reclaimed)?;
    Ok(dict.into_any().unbind())
}

fn stmt_cache_stats_to_py(py: Python<'_>, client: &MssqlClient) -> PyResult<Py<PyAny>> {
    let Some(st) = client.broker().statement_cache_stats() else {
        return Ok(py.None());
    };
    let dict = PyDict::new(py);
    dict.set_item("capacity", st.capacity)?;
    dict.set_item("hits", st.hits)?;
    dict.set_item("misses", st.misses)?;
    dict.set_item("inserts", st.inserts)?;
    dict.set_item("evictions", st.evictions)?;
    Ok(dict.into_any().unbind())
}

/// Synchronous pure-Rust Microsoft SQL Server (TDS 7.4) client exposed to Python (`vertebra.db.adapters.mssql._native.SyncMSSQLClient`).
#[pyclass(
    name = "SyncMSSQLClient",
    module = "vertebra.db.adapters.mssql._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct SyncMSSQLClient {
    inner: Arc<MssqlClient>,
    lease: Arc<Mutex<Option<LeaseGuard>>>,
}

impl SyncMSSQLClient {
    /// Borrow the underlying [`MssqlClient`].
    pub fn inner(&self) -> &Arc<MssqlClient> {
        &self.inner
    }

    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<PyAny>> {
        let status = raw_status(status)?;
        let (rewritten, bound) =
            prepare_sql_and_params(sql, params).map_err(|e| mssql_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        let encoded = run_sync_with_completion_queue(py, async move {
            let result = client.query(rewritten, bound).await?;
            Ok::<WireResult, MssqlError>(encode_mssql_wire(&result, query))
        })
        .map_err(|e| mssql_error_to_py(py, e))?;
        encoded.into_response(py, status)
    }
}

#[pymethods]
impl SyncMSSQLClient {
    #[new]
    #[pyo3(signature = (
        dsn=None,
        *,
        host=None,
        port=None,
        instance_name=None,
        database=None,
        user=None,
        password=None,
        application_name=None,
        encryption=None,
        trust_server_certificate=None,
        tls_profile=None,
        ca_pem=None,
        client_cert_pem=None,
        client_key_pem=None,
        server_name=None,
        connect_timeout_ms=None,
        query_timeout_ms=None,
        pool_size=5,
        max_overflow=10,
        statement_cache_capacity=128,
        read_only_intent=false,
        cloudsql_instance=None,
        cloudsql_ip_type="PUBLIC",
        cloudsql_auth_type="PASSWORD",
        cloudsql_proxy_addr=None,
        aad_token=None
    ))]
    fn new(
        py: Python<'_>,
        dsn: Option<&str>,
        host: Option<String>,
        port: Option<i64>,
        instance_name: Option<String>,
        database: Option<String>,
        user: Option<String>,
        password: Option<String>,
        application_name: Option<String>,
        encryption: Option<&str>,
        trust_server_certificate: Option<bool>,
        tls_profile: Option<&str>,
        ca_pem: Option<Vec<u8>>,
        client_cert_pem: Option<Vec<u8>>,
        client_key_pem: Option<Vec<u8>>,
        server_name: Option<String>,
        connect_timeout_ms: Option<u64>,
        query_timeout_ms: Option<u64>,
        pool_size: u32,
        max_overflow: u32,
        statement_cache_capacity: u32,
        read_only_intent: bool,
        cloudsql_instance: Option<String>,
        cloudsql_ip_type: &str,
        cloudsql_auth_type: &str,
        cloudsql_proxy_addr: Option<String>,
        aad_token: Option<String>,
    ) -> PyResult<Self> {
        let cfg = build_mssql_config(
            dsn,
            host,
            port,
            instance_name,
            database,
            user,
            password,
            application_name,
            encryption,
            trust_server_certificate,
            tls_profile,
            ca_pem,
            client_cert_pem,
            client_key_pem,
            server_name,
            connect_timeout_ms,
            query_timeout_ms,
            pool_size,
            max_overflow,
            statement_cache_capacity,
            read_only_intent,
            cloudsql_instance,
            cloudsql_ip_type,
            cloudsql_auth_type,
            cloudsql_proxy_addr,
            aad_token,
        )
        .map_err(|e| mssql_error_to_py(py, e))?;
        let client = MssqlClient::new(cfg).map_err(|e| mssql_error_to_py(py, e))?;
        Ok(Self {
            inner: Arc::new(client),
            lease: Arc::new(Mutex::new(None)),
        })
    }

    #[getter]
    fn dsn(&self) -> &str {
        &self.inner.config().dsn
    }

    #[getter]
    fn host(&self) -> &str {
        &self.inner.config().host
    }

    #[getter]
    fn port(&self) -> Option<u16> {
        self.inner.config().port
    }

    #[getter]
    fn instance_name(&self) -> Option<&str> {
        self.inner.config().instance_name.as_deref()
    }

    #[getter]
    fn database(&self) -> &str {
        &self.inner.config().database
    }

    #[getter]
    fn user(&self) -> &str {
        &self.inner.config().user
    }

    #[getter]
    fn application_name(&self) -> &str {
        &self.inner.config().application_name
    }

    #[getter]
    fn encryption(&self) -> &str {
        self.inner.config().encryption.as_str()
    }

    #[getter]
    fn trust_server_certificate(&self) -> bool {
        self.inner.config().trust_server_certificate
    }

    #[getter]
    fn tls_profile(&self) -> &'static str {
        self.inner.config().tls_profile.as_str()
    }

    #[getter]
    fn pool_size(&self) -> u32 {
        self.inner.config().pool_size
    }

    #[getter]
    fn max_overflow(&self) -> u32 {
        self.inner.config().max_overflow
    }

    #[getter]
    fn statement_cache_capacity(&self) -> u32 {
        self.inner.config().statement_cache_capacity
    }

    #[getter]
    fn read_only_intent(&self) -> bool {
        self.inner.config().read_only_intent
    }

    #[getter]
    fn cloudsql_instance(&self) -> Option<String> {
        self.inner.config().cloudsql.as_ref().map(|c| {
            format!(
                "{}:{}:{}",
                c.instance_uri.project, c.instance_uri.region, c.instance_uri.instance
            )
        })
    }

    #[getter]
    fn in_transaction(&self) -> bool {
        self.inner.in_transaction()
    }

    #[getter]
    fn routing_destination(&self) -> Option<(String, u16)> {
        self.inner.routing_destination()
    }

    #[getter]
    fn closed(&self) -> bool {
        self.inner.is_closed()
    }

    fn __repr__(&self) -> String {
        let cfg = self.inner.config();
        let aad_token = cfg.effective_aad_token().as_ref().map(|_| "[REDACTED]");
        format!(
            "SyncMSSQLClient(dsn={cfg}, host={:?}, port={:?}, instance_name={:?}, database={:?}, user={:?}, password=\"[REDACTED]\", aad_token={:?}, encryption={:?}, cloudsql_instance={:?}, closed={})",
            cfg.host,
            cfg.port,
            cfg.instance_name,
            cfg.database,
            cfg.user,
            aad_token,
            cfg.encryption.as_str(),
            self.cloudsql_instance(),
            self.inner.is_closed()
        )
    }

    #[pyo3(signature = (aad_token=None))]
    fn set_aad_token(&self, py: Python<'_>, aad_token: Option<String>) -> PyResult<()> {
        self.inner
            .config()
            .set_aad_token(aad_token)
            .map_err(|e| mssql_error_to_py(py, e))
    }

    fn connect(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.connect().await })
            .map_err(|e| mssql_error_to_py(py, e))
    }

    fn ping(&self, py: Python<'_>) -> PyResult<bool> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.ping().await })
            .map_err(|e| mssql_error_to_py(py, e))
    }

    fn reset_session(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.reset_session().await })
            .map_err(|e| mssql_error_to_py(py, e))
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        let res = run_sync_with_completion_queue(py, async move { client.close().await })
            .map_err(|e| mssql_error_to_py(py, e));
        self.release_lease(py);
        res
    }

    fn attach_lease(&self, py: Python<'_>, release: Py<PyAny>) {
        let prev = {
            let mut guard = self
                .lease
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.replace(LeaseGuard::new(release))
        };
        if let Some(mut old) = prev {
            old.release(py);
        }
    }

    fn release_lease(&self, py: Python<'_>) {
        let prev = {
            let mut guard = self
                .lease
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.take()
        };
        if let Some(mut old) = prev {
            old.release(py);
        }
    }

    #[pyo3(signature = (*, lazy_begin = false))]
    fn cursor(&self, lazy_begin: bool) -> cursor::SyncMSSQLCursor {
        cursor::SyncMSSQLCursor::new(Arc::clone(&self.inner), lazy_begin)
    }

    fn cancel(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.cancel().await })
            .map_err(|e| mssql_error_to_py(py, e))
    }

    #[pyo3(signature = (sql, parameters=None))]
    fn execute(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<u64> {
        let (rewritten, params) =
            prepare_sql_and_params(sql, parameters).map_err(|e| mssql_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.execute(rewritten, params).await })
            .map_err(|e| mssql_error_to_py(py, e))
    }

    #[pyo3(signature = (sql, params=None, *, status=200))]
    fn fetch_json_bytes(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Py<PyAny>> {
        self.fetch_wire(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::JsonBytes),
        )
    }

    #[pyo3(signature = (sql, params=None, *, status=200))]
    fn fetch_msgpack_bytes(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Py<PyAny>> {
        self.fetch_wire(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::MsgPackBytes),
        )
    }

    #[pyo3(signature = (sql, params=None, *, status=200))]
    fn fetch_raw_json_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Py<PyAny>> {
        self.fetch_wire(py, sql, params, status, WireQuery::JsonValue)
    }

    fn execute_many(
        &self,
        py: Python<'_>,
        sql: &str,
        parameter_sets: &Bound<'_, PyAny>,
    ) -> PyResult<u64> {
        let batches = prepare_many_sql_and_params(sql, parameter_sets)
            .map_err(|e| mssql_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.execute_many(batches).await })
            .map_err(|e| mssql_error_to_py(py, e))
    }

    #[pyo3(signature = (isolation_level=None))]
    fn begin(&self, py: Python<'_>, isolation_level: Option<String>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move {
            client.begin_transaction(isolation_level).await
        })
        .map_err(|e| mssql_error_to_py(py, e))
    }

    fn commit(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.commit_transaction().await })
            .map_err(|e| mssql_error_to_py(py, e))
    }

    fn rollback(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.rollback_transaction().await })
            .map_err(|e| mssql_error_to_py(py, e))
    }

    fn savepoint(&self, py: Python<'_>, name: String) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.savepoint(name).await })
            .map_err(|e| mssql_error_to_py(py, e))
    }

    fn rollback_to_savepoint(&self, py: Python<'_>, name: String) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.rollback_to_savepoint(name).await })
            .map_err(|e| mssql_error_to_py(py, e))
    }

    fn release_savepoint(&self, py: Python<'_>, name: String) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.release_savepoint(name).await })
            .map_err(|e| mssql_error_to_py(py, e))
    }

    #[pyo3(signature = (sql, parameters=None))]
    fn select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let (rewritten, params) =
            prepare_sql_and_params(sql, parameters).map_err(|e| mssql_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        let (shm_name, byte_len, row_count, region) =
            run_sync_with_completion_queue(py, async move {
                client.select_to_arrow(rewritten, params).await
            })
            .map_err(|e| mssql_error_to_py(py, e))?;
        construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region)
    }

    #[pyo3(signature = (sql, parameters=None, batch_size=1024))]
    fn stream_arrow_batches(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<Py<PyAny>> {
        let (rewritten, params) =
            prepare_sql_and_params(sql, parameters).map_err(|e| mssql_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        let batches = run_sync_with_completion_queue(py, async move {
            client
                .stream_arrow_batches(rewritten, params, batch_size)
                .await
        })
        .map_err(|e| mssql_error_to_py(py, e))?;

        let list = PyList::empty(py);
        for (shm_name, byte_len, row_count, region) in batches {
            let cursor = construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region)?;
            list.append(cursor)?;
        }
        Ok(list.into_any().unbind())
    }

    #[pyo3(signature = (table, source, columns=None))]
    fn load_from_arrow(
        &self,
        py: Python<'_>,
        table: String,
        source: &Bound<'_, PyAny>,
        columns: Option<Vec<String>>,
    ) -> PyResult<u64> {
        let ingest_source =
            extract_arrow_ingest_source(py, source).map_err(|e| mssql_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move {
            match ingest_source {
                ArrowIngestSource::FfiStream(input) => {
                    client.load_from_arrow_stream(table, input, columns).await
                }
                ArrowIngestSource::IpcBytes(bytes) => {
                    client.load_from_arrow_ipc(table, bytes, columns).await
                }
                ArrowIngestSource::ShmName(name) => {
                    client.load_from_arrow_shm(table, name, columns).await
                }
            }
        })
        .map_err(|e| mssql_error_to_py(py, e))
    }

    fn lease_stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        lease_stats_to_py(py, &self.inner)
    }

    fn statement_cache_stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        stmt_cache_stats_to_py(py, &self.inner)
    }
}

/// Asynchronous pure-Rust Microsoft SQL Server (TDS 7.4) client exposed to Python (`vertebra.db.adapters.mssql._native.AsyncMSSQLClient`).
#[pyclass(
    name = "AsyncMSSQLClient",
    module = "vertebra.db.adapters.mssql._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct AsyncMSSQLClient {
    inner: Arc<MssqlClient>,
    lease: Arc<Mutex<Option<LeaseGuard>>>,
}

impl AsyncMSSQLClient {
    /// Borrow the underlying [`MssqlClient`].
    pub fn inner(&self) -> &Arc<MssqlClient> {
        &self.inner
    }

    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<TaskAwaitable> {
        let status = raw_status(status)?;
        let (rewritten, bound) =
            prepare_sql_and_params(sql, params).map_err(|e| mssql_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let result = client.query(rewritten, bound).await?;
                Ok::<WireResult, MssqlError>(encode_mssql_wire(&result, query))
            },
            move |py, encoded| encoded.into_response(py, status),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }
}

#[pymethods]
impl AsyncMSSQLClient {
    #[new]
    #[pyo3(signature = (
        dsn=None,
        *,
        host=None,
        port=None,
        instance_name=None,
        database=None,
        user=None,
        password=None,
        application_name=None,
        encryption=None,
        trust_server_certificate=None,
        tls_profile=None,
        ca_pem=None,
        client_cert_pem=None,
        client_key_pem=None,
        server_name=None,
        connect_timeout_ms=None,
        query_timeout_ms=None,
        pool_size=5,
        max_overflow=10,
        statement_cache_capacity=128,
        read_only_intent=false,
        cloudsql_instance=None,
        cloudsql_ip_type="PUBLIC",
        cloudsql_auth_type="PASSWORD",
        cloudsql_proxy_addr=None,
        aad_token=None
    ))]
    fn new(
        py: Python<'_>,
        dsn: Option<&str>,
        host: Option<String>,
        port: Option<i64>,
        instance_name: Option<String>,
        database: Option<String>,
        user: Option<String>,
        password: Option<String>,
        application_name: Option<String>,
        encryption: Option<&str>,
        trust_server_certificate: Option<bool>,
        tls_profile: Option<&str>,
        ca_pem: Option<Vec<u8>>,
        client_cert_pem: Option<Vec<u8>>,
        client_key_pem: Option<Vec<u8>>,
        server_name: Option<String>,
        connect_timeout_ms: Option<u64>,
        query_timeout_ms: Option<u64>,
        pool_size: u32,
        max_overflow: u32,
        statement_cache_capacity: u32,
        read_only_intent: bool,
        cloudsql_instance: Option<String>,
        cloudsql_ip_type: &str,
        cloudsql_auth_type: &str,
        cloudsql_proxy_addr: Option<String>,
        aad_token: Option<String>,
    ) -> PyResult<Self> {
        let cfg = build_mssql_config(
            dsn,
            host,
            port,
            instance_name,
            database,
            user,
            password,
            application_name,
            encryption,
            trust_server_certificate,
            tls_profile,
            ca_pem,
            client_cert_pem,
            client_key_pem,
            server_name,
            connect_timeout_ms,
            query_timeout_ms,
            pool_size,
            max_overflow,
            statement_cache_capacity,
            read_only_intent,
            cloudsql_instance,
            cloudsql_ip_type,
            cloudsql_auth_type,
            cloudsql_proxy_addr,
            aad_token,
        )
        .map_err(|e| mssql_error_to_py(py, e))?;
        let client = MssqlClient::new(cfg).map_err(|e| mssql_error_to_py(py, e))?;
        Ok(Self {
            inner: Arc::new(client),
            lease: Arc::new(Mutex::new(None)),
        })
    }

    #[getter]
    fn dsn(&self) -> &str {
        &self.inner.config().dsn
    }

    #[getter]
    fn host(&self) -> &str {
        &self.inner.config().host
    }

    #[getter]
    fn port(&self) -> Option<u16> {
        self.inner.config().port
    }

    #[getter]
    fn instance_name(&self) -> Option<&str> {
        self.inner.config().instance_name.as_deref()
    }

    #[getter]
    fn database(&self) -> &str {
        &self.inner.config().database
    }

    #[getter]
    fn user(&self) -> &str {
        &self.inner.config().user
    }

    #[getter]
    fn application_name(&self) -> &str {
        &self.inner.config().application_name
    }

    #[getter]
    fn encryption(&self) -> &str {
        self.inner.config().encryption.as_str()
    }

    #[getter]
    fn trust_server_certificate(&self) -> bool {
        self.inner.config().trust_server_certificate
    }

    #[getter]
    fn tls_profile(&self) -> &'static str {
        self.inner.config().tls_profile.as_str()
    }

    #[getter]
    fn pool_size(&self) -> u32 {
        self.inner.config().pool_size
    }

    #[getter]
    fn max_overflow(&self) -> u32 {
        self.inner.config().max_overflow
    }

    #[getter]
    fn statement_cache_capacity(&self) -> u32 {
        self.inner.config().statement_cache_capacity
    }

    #[getter]
    fn read_only_intent(&self) -> bool {
        self.inner.config().read_only_intent
    }

    #[getter]
    fn cloudsql_instance(&self) -> Option<String> {
        self.inner.config().cloudsql.as_ref().map(|c| {
            format!(
                "{}:{}:{}",
                c.instance_uri.project, c.instance_uri.region, c.instance_uri.instance
            )
        })
    }

    #[getter]
    fn in_transaction(&self) -> bool {
        self.inner.in_transaction()
    }

    #[getter]
    fn routing_destination(&self) -> Option<(String, u16)> {
        self.inner.routing_destination()
    }

    #[getter]
    fn closed(&self) -> bool {
        self.inner.is_closed()
    }

    fn __repr__(&self) -> String {
        let cfg = self.inner.config();
        let aad_token = cfg.effective_aad_token().as_ref().map(|_| "[REDACTED]");
        format!(
            "AsyncMSSQLClient(dsn={cfg}, host={:?}, port={:?}, instance_name={:?}, database={:?}, user={:?}, password=\"[REDACTED]\", aad_token={:?}, encryption={:?}, cloudsql_instance={:?}, closed={})",
            cfg.host,
            cfg.port,
            cfg.instance_name,
            cfg.database,
            cfg.user,
            aad_token,
            cfg.encryption.as_str(),
            self.cloudsql_instance(),
            self.inner.is_closed()
        )
    }

    #[pyo3(signature = (aad_token=None))]
    fn set_aad_token(&self, py: Python<'_>, aad_token: Option<String>) -> PyResult<()> {
        self.inner
            .config()
            .set_aad_token(aad_token)
            .map_err(|e| mssql_error_to_py(py, e))
    }

    fn connect(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.connect().await },
            |py, ()| Ok(py.None()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    fn ping(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.ping().await },
            |py, ok| Ok(ok.into_pyobject(py)?.to_owned().into_any().unbind()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    fn reset_session(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.reset_session().await },
            |py, ()| Ok(py.None()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    fn close(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        let lease = Arc::clone(&self.lease);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let res = client.close().await;
                let guard = lease
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                drop(guard);
                res
            },
            |py, ()| Ok(py.None()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    fn attach_lease(&self, py: Python<'_>, release: Py<PyAny>) {
        let prev = {
            let mut guard = self
                .lease
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.replace(LeaseGuard::new(release))
        };
        if let Some(mut old) = prev {
            old.release(py);
        }
    }

    fn release_lease(&self, py: Python<'_>) {
        let prev = {
            let mut guard = self
                .lease
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.take()
        };
        if let Some(mut old) = prev {
            old.release(py);
        }
    }

    #[pyo3(signature = (*, lazy_begin = false))]
    fn cursor(&self, lazy_begin: bool) -> cursor::AsyncMSSQLCursor {
        cursor::AsyncMSSQLCursor::new(Arc::clone(&self.inner), lazy_begin)
    }

    fn cancel(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.cancel().await },
            |py, ()| Ok(py.None()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (sql, parameters=None))]
    fn execute(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let (rewritten, params) =
            prepare_sql_and_params(sql, parameters).map_err(|e| mssql_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.execute(rewritten, params).await },
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (sql, params=None, *, status=200))]
    fn fetch_json_bytes(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<TaskAwaitable> {
        self.fetch_wire(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::JsonBytes),
        )
    }

    #[pyo3(signature = (sql, params=None, *, status=200))]
    fn fetch_msgpack_bytes(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<TaskAwaitable> {
        self.fetch_wire(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::MsgPackBytes),
        )
    }

    #[pyo3(signature = (sql, params=None, *, status=200))]
    fn fetch_raw_json_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<TaskAwaitable> {
        self.fetch_wire(py, sql, params, status, WireQuery::JsonValue)
    }

    fn execute_many(
        &self,
        py: Python<'_>,
        sql: &str,
        parameter_sets: &Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        let batches = prepare_many_sql_and_params(sql, parameter_sets)
            .map_err(|e| mssql_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.execute_many(batches).await },
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (isolation_level=None))]
    fn begin(&self, py: Python<'_>, isolation_level: Option<String>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.begin_transaction(isolation_level).await },
            |py, ()| Ok(py.None()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    fn commit(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.commit_transaction().await },
            |py, ()| Ok(py.None()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    fn rollback(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.rollback_transaction().await },
            |py, ()| Ok(py.None()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    fn savepoint(&self, py: Python<'_>, name: String) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.savepoint(name).await },
            |py, ()| Ok(py.None()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    fn rollback_to_savepoint(&self, py: Python<'_>, name: String) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.rollback_to_savepoint(name).await },
            |py, ()| Ok(py.None()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    fn release_savepoint(&self, py: Python<'_>, name: String) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.release_savepoint(name).await },
            |py, ()| Ok(py.None()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (sql, parameters=None))]
    fn select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let (rewritten, params) =
            prepare_sql_and_params(sql, parameters).map_err(|e| mssql_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.select_to_arrow(rewritten, params).await },
            |py, (shm_name, byte_len, row_count, region)| {
                construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region)
            },
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (sql, parameters=None, batch_size=1024))]
    fn stream_arrow_batches(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<TaskAwaitable> {
        let (rewritten, params) =
            prepare_sql_and_params(sql, parameters).map_err(|e| mssql_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                client
                    .stream_arrow_batches(rewritten, params, batch_size)
                    .await
            },
            |py, batches| {
                let list = PyList::empty(py);
                for (shm_name, byte_len, row_count, region) in batches {
                    let cursor =
                        construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region)?;
                    list.append(cursor)?;
                }
                Ok(list.into_any().unbind())
            },
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (table, source, columns=None))]
    fn load_from_arrow(
        &self,
        py: Python<'_>,
        table: String,
        source: &Bound<'_, PyAny>,
        columns: Option<Vec<String>>,
    ) -> PyResult<TaskAwaitable> {
        let ingest_source =
            extract_arrow_ingest_source(py, source).map_err(|e| mssql_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                match ingest_source {
                    ArrowIngestSource::FfiStream(input) => {
                        client.load_from_arrow_stream(table, input, columns).await
                    }
                    ArrowIngestSource::IpcBytes(bytes) => {
                        client.load_from_arrow_ipc(table, bytes, columns).await
                    }
                    ArrowIngestSource::ShmName(name) => {
                        client.load_from_arrow_shm(table, name, columns).await
                    }
                }
            },
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
            mssql_error_to_py,
            MSSQL_COMPLETION_DRAINER_ATTR,
        )
    }

    fn lease_stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        lease_stats_to_py(py, &self.inner)
    }

    fn statement_cache_stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        stmt_cache_stats_to_py(py, &self.inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::MssqlErrorKind;

    fn build_simple(
        dsn: Option<&str>,
        host: Option<String>,
        port: Option<i64>,
        instance_name: Option<String>,
    ) -> Result<MssqlClientConfig, MssqlError> {
        build_mssql_config(
            dsn,
            host,
            port,
            instance_name,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            5,
            10,
            128,
            false,
            None,
            "PUBLIC",
            "PASSWORD",
            None,
            None,
        )
    }

    #[test]
    fn build_mssql_config_handles_named_instances_and_nullable_port() {
        let host_inst = build_simple(None, Some(r"db\SQLEXPRESS".to_string()), None, None).unwrap();
        assert_eq!(host_inst.host, "db");
        assert_eq!(host_inst.instance_name.as_deref(), Some("SQLEXPRESS"));
        assert_eq!(host_inst.port, None);

        let dsn_explicit_port = build_simple(
            Some("mssql://sa:pw@db:14330/master?instance_name=SQLEXPRESS"),
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(dsn_explicit_port.host, "db");
        assert_eq!(dsn_explicit_port.port, Some(14330));
        assert_eq!(
            dsn_explicit_port.instance_name.as_deref(),
            Some("SQLEXPRESS")
        );

        let dsn_no_port_plus_inst_kwarg = build_simple(
            Some("mssql://sa:pw@db/master"),
            None,
            None,
            Some("SQLEXPRESS".to_string()),
        )
        .unwrap();
        assert_eq!(dsn_no_port_plus_inst_kwarg.port, None);
        assert_eq!(
            dsn_no_port_plus_inst_kwarg.instance_name.as_deref(),
            Some("SQLEXPRESS")
        );

        let dsn_explicit_1433_plus_inst_kwarg = build_simple(
            Some("mssql://sa:pw@db:1433/master"),
            None,
            None,
            Some("SQLEXPRESS".to_string()),
        )
        .unwrap();
        assert_eq!(dsn_explicit_1433_plus_inst_kwarg.port, Some(1433));
        assert_eq!(
            dsn_explicit_1433_plus_inst_kwarg.instance_name.as_deref(),
            Some("SQLEXPRESS")
        );

        let conflict = build_simple(
            None,
            Some(r"db\INST_A".to_string()),
            None,
            Some("INST_B".to_string()),
        )
        .expect_err("conflicting instance names must fail");
        assert_eq!(conflict.kind, MssqlErrorKind::Interface);

        let sync_client = SyncMSSQLClient {
            inner: Arc::new(MssqlClient::new(host_inst).unwrap()),
            lease: Arc::new(Mutex::new(None)),
        };
        assert_eq!(sync_client.port(), None);
        assert_eq!(sync_client.instance_name(), Some("SQLEXPRESS"));
        let sync_repr = sync_client.__repr__();
        assert!(sync_repr.contains("port=None"), "{sync_repr}");
        assert!(
            sync_repr.contains("instance_name=Some(\"SQLEXPRESS\")"),
            "{sync_repr}"
        );

        let async_client = AsyncMSSQLClient {
            inner: Arc::new(MssqlClient::new(dsn_explicit_port).unwrap()),
            lease: Arc::new(Mutex::new(None)),
        };
        assert_eq!(async_client.port(), Some(14330));
        assert_eq!(async_client.instance_name(), Some("SQLEXPRESS"));
        let async_repr = async_client.__repr__();
        assert!(async_repr.contains("port=Some(14330)"), "{async_repr}");
        assert!(
            async_repr.contains("instance_name=Some(\"SQLEXPRESS\")"),
            "{async_repr}"
        );
    }
}

#[cfg(test)]
mod wire_encode_tests {
    use super::*;
    use crate::codecs::MssqlColumnMeta;
    use tiberius::ColumnType;

    #[test]
    fn encodes_mssql_rows_json_msgpack_and_non_finite() {
        let result = MssqlQueryResult {
            columns: vec![
                MssqlColumnMeta {
                    name: "id".to_owned(),
                    column_type: ColumnType::Int8,
                },
                MssqlColumnMeta {
                    name: "label".to_owned(),
                    column_type: ColumnType::NVarchar,
                },
                MssqlColumnMeta {
                    name: "flag".to_owned(),
                    column_type: ColumnType::Bit,
                },
            ],
            rows: vec![vec![
                MssqlCellValue::Int64(1),
                MssqlCellValue::String("ok".to_owned()),
                MssqlCellValue::Bool(true),
            ]],
            rows_affected: 1,
            extra_sets: Vec::new(),
        };
        let json = encode_mssql_wire(&result, WireQuery::Rows(WireOutputFormat::JsonBytes));
        assert_eq!(json.row_count, 1);
        assert_eq!(
            String::from_utf8(json.payload.unwrap().unwrap()).unwrap(),
            r#"[{"id":1,"label":"ok","flag":true}]"#
        );

        let mp = encode_mssql_wire(&result, WireQuery::Rows(WireOutputFormat::MsgPackBytes));
        assert!(!mp.payload.unwrap().unwrap().is_empty());

        let nan_res = MssqlQueryResult {
            columns: vec![MssqlColumnMeta {
                name: "x".to_owned(),
                column_type: ColumnType::Float8,
            }],
            rows: vec![vec![MssqlCellValue::Float64(f64::INFINITY)]],
            rows_affected: 1,
            extra_sets: Vec::new(),
        };
        assert!(
            encode_mssql_wire(&nan_res, WireQuery::Rows(WireOutputFormat::JsonBytes))
                .payload
                .is_err()
        );
        assert!(
            encode_mssql_wire(&nan_res, WireQuery::Rows(WireOutputFormat::MsgPackBytes))
                .payload
                .is_ok()
        );
    }
}
