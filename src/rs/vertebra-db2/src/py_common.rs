//! Shared PyO3 config kwargs parsing, token provider bridge, redacted `repr`, telemetry dict
//! builders, and connection/stream state shared across sync and async Db2 PyO3 classes.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyList, PyTuple};
use vertebra_db::py_async::{WireResult, db_runtime_handle};
use vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer};
use vertebra_db::py_cursor::{DEFAULT_PLAN_CACHE_CAPACITY, lock_state, names_to_py_list};
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, WireQuery, encode_wire_result, extract_raw_json_value,
    write_json_cell,
};

pub(crate) use vertebra_db::lease_guard::{LeaseGuard, LeaseSlot};
pub(crate) use vertebra_db::py_async::{
    construct_py_arrow_cursor, raw_status, run_sync_with_completion_queue,
};

use crate::arrow_export::ShmArrowBatchPart;
use crate::broker::Db2BrokerBackend;
use crate::codecs::{Db2CellValue, Db2Param};
use crate::config::{
    DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_DB2_PORT, DEFAULT_DB2_TLS_PORT, DEFAULT_FETCH_BATCH_SIZE,
    DEFAULT_LOB_CHUNK_SIZE, DEFAULT_QUERY_TIMEOUT_MS, Db2AuthMethod, Db2ClientConfig,
    Db2SecmecMode, Db2SecurityMode, Db2TlsProfile, Db2TokenProvider, Db2TokenSource,
    parse_db2_dsn_unvalidated, parse_secmec_mode, parse_security_option,
};
use crate::connection::Db2Connection;
use crate::cursor::{SharedCancelSlot, SharedConnection};
use crate::errors::{Db2Error, db2_error_to_py};
use crate::py_codecs::{cell_to_py, row_to_py_tuple, rows_to_py_dicts};
use crate::runner::{Db2StatementOutcome, Db2StatementRunner, extract_first_scalar};
use crate::secrets::Db2StagedSecrets;
use crate::streaming::{
    Db2ArrowBatchChannel, Db2LobChannel, Db2LobChunkSource, Db2OwnedConn, open_arrow_batch_stream,
    open_lob_stream, run_to_arrow_shm,
};

fn extract_str_opt(key: &str, val: &Bound<'_, PyAny>) -> Result<Option<String>, Db2Error> {
    if val.is_none() {
        return Ok(None);
    }
    val.extract::<String>()
        .map(Some)
        .map_err(|_| Db2Error::config(format!("Db2 option `{key}` must be a str")))
}

fn extract_bool_opt(key: &str, val: &Bound<'_, PyAny>) -> Result<Option<bool>, Db2Error> {
    if val.is_none() {
        return Ok(None);
    }
    if let Ok(b) = val.cast::<PyBool>() {
        return Ok(Some(b.is_true()));
    }
    Err(Db2Error::config(format!(
        "Db2 option `{key}` must be a bool"
    )))
}

fn extract_i64_opt(key: &str, val: &Bound<'_, PyAny>) -> Result<Option<i64>, Db2Error> {
    if val.is_none() {
        return Ok(None);
    }
    if val.is_instance_of::<PyBool>() {
        return Err(Db2Error::config(format!(
            "Db2 option `{key}` must be an int, not bool"
        )));
    }
    val.extract::<i64>()
        .map(Some)
        .map_err(|_| Db2Error::config(format!("Db2 option `{key}` must be an int")))
}

fn extract_bytes_opt(key: &str, val: &Bound<'_, PyAny>) -> Result<Option<Vec<u8>>, Db2Error> {
    if val.is_none() {
        return Ok(None);
    }
    if let Some(bytes) = copy_bytes_like(val) {
        return Ok(Some(bytes));
    }
    match copy_contiguous_buffer(val) {
        Ok(Some(bytes)) => Ok(Some(bytes)),
        Ok(None) => Err(Db2Error::config(format!(
            "Db2 option `{key}` must be bytes, bytearray, or a C-contiguous buffer"
        ))),
        Err(err) => Err(Db2Error::config(format!("invalid `{key}` buffer: {err}"))),
    }
}

fn build_token_provider(val: &Bound<'_, PyAny>) -> Result<Db2TokenProvider, Db2Error> {
    if !val.is_callable() {
        return Err(Db2Error::config(
            "token_provider must be a synchronous callable returning bytes",
        ));
    }
    let callable: Py<PyAny> = val.clone().unbind();
    Ok(Arc::new(move || {
        Python::attach(|py| {
            let result = callable.call0(py).map_err(|err| {
                Db2Error::config(format!("token_provider raised an error: {err}"))
            })?;
            let bound = result.bind(py);
            if let Some(bytes) = copy_bytes_like(bound) {
                return Ok(bytes);
            }
            match copy_contiguous_buffer(bound) {
                Ok(Some(bytes)) => Ok(bytes),
                Ok(None) | Err(_) => Err(Db2Error::config("token_provider must return bytes")),
            }
        })
    }))
}

fn parse_tls_profile_kwarg(raw: &str) -> Result<Db2TlsProfile, Db2Error> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "compatible" => Ok(Db2TlsProfile::Compatible),
        "strict" => Ok(Db2TlsProfile::Strict),
        other => Err(Db2Error::config(format!(
            "unsupported Db2 tls_profile `{other}`; expected compatible"
        ))),
    }
}

fn default_unvalidated_config() -> Db2ClientConfig {
    Db2ClientConfig {
        dsn: String::new(),
        host: String::new(),
        port: DEFAULT_DB2_PORT,
        database: String::new(),
        application_name: "vertebra".to_string(),
        current_schema: None,
        security: Db2SecurityMode::None,
        tls_enabled: false,
        tls_profile: Db2TlsProfile::Compatible,
        trust_server_certificate: false,
        ca_pem: None,
        server_name: None,
        auth: Db2AuthMethod::Password {
            user: String::new(),
            password: String::new(),
            secmec: Db2SecmecMode::Auto,
        },
        connect_timeout_ms: DEFAULT_CONNECT_TIMEOUT_MS,
        query_timeout_ms: DEFAULT_QUERY_TIMEOUT_MS,
        pool_min_size: 1,
        pool_max_size: 10,
        statement_cache_capacity: DEFAULT_PLAN_CACHE_CAPACITY,
        fetch_batch_size: DEFAULT_FETCH_BATCH_SIZE,
        lob_chunk_size: DEFAULT_LOB_CHUNK_SIZE,
        enable_lowercase_column_names: true,
    }
}

/// Build and validate a [`Db2ClientConfig`] from an optional `dsn` plus Python `**kwargs`.
pub(crate) fn build_config_from_kwargs(
    dsn: Option<&str>,
    kwargs: Option<&Bound<'_, PyDict>>,
) -> Result<Db2ClientConfig, Db2Error> {
    let mut dsn_from_kwargs: Option<String> = None;
    let mut host_kw: Option<String> = None;
    let mut port_kw: Option<u16> = None;
    let mut database_kw: Option<String> = None;
    let mut user_kw: Option<String> = None;
    let mut password_kw: Option<String> = None;
    let mut application_name_kw: Option<String> = None;
    let mut current_schema_kw: Option<String> = None;
    let mut security_kw: Option<Db2SecurityMode> = None;
    let mut secmec_kw: Option<Db2SecmecMode> = None;
    let mut tls_enabled_kw: Option<bool> = None;
    let mut tls_profile_kw: Option<Db2TlsProfile> = None;
    let mut trust_server_certificate_kw: Option<bool> = None;
    let mut ca_pem_kw: Option<Vec<u8>> = None;
    let mut server_name_kw: Option<String> = None;
    let mut krb_token_kw: Option<Vec<u8>> = None;
    let mut krb_principal_kw: Option<String> = None;
    let mut token_provider_kw: Option<Db2TokenProvider> = None;
    let mut connect_timeout_ms_kw: Option<u64> = None;
    let mut query_timeout_ms_kw: Option<u64> = None;
    let mut pool_min_size_kw: Option<u32> = None;
    let mut pool_max_size_kw: Option<u32> = None;
    let mut statement_cache_capacity_kw: Option<usize> = None;
    let mut fetch_batch_size_kw: Option<usize> = None;
    let mut lob_chunk_size_kw: Option<usize> = None;
    let mut enable_lowercase_column_names_kw: Option<bool> = None;

    if let Some(dict) = kwargs {
        for (raw_k, val) in dict.iter() {
            let key: String = raw_k
                .extract()
                .map_err(|_| Db2Error::programming("keyword argument names must be str"))?;
            match key.as_str() {
                "dsn" => {
                    if let Some(s) = extract_str_opt("dsn", &val)? {
                        if dsn.is_some() {
                            return Err(Db2Error::programming(
                                "got multiple values for argument 'dsn'",
                            ));
                        }
                        dsn_from_kwargs = Some(s);
                    }
                }
                "host" => host_kw = extract_str_opt("host", &val)?,
                "port" => {
                    if let Some(p) = extract_i64_opt("port", &val)? {
                        let port = u16::try_from(p).ok().filter(|&v| v > 0).ok_or_else(|| {
                            Db2Error::config(format!("Db2 port `{p}` must be in 1..=65535"))
                        })?;
                        port_kw = Some(port);
                    }
                }
                "database" => database_kw = extract_str_opt("database", &val)?,
                "user" => user_kw = extract_str_opt("user", &val)?,
                "password" => password_kw = extract_str_opt("password", &val)?,
                "application_name" => {
                    application_name_kw = extract_str_opt("application_name", &val)?
                }
                "current_schema" => current_schema_kw = extract_str_opt("current_schema", &val)?,
                "security" => {
                    if let Some(s) = extract_str_opt("security", &val)? {
                        security_kw = Some(parse_security_option(Some(&s))?);
                    }
                }
                "secmec" => {
                    if !val.is_none() {
                        if let Ok(s) = val.extract::<String>() {
                            secmec_kw = Some(parse_secmec_mode(Some(&s))?);
                        } else if let Some(n) = extract_i64_opt("secmec", &val)? {
                            secmec_kw = Some(parse_secmec_mode(Some(&n.to_string()))?);
                        } else {
                            return Err(Db2Error::config(
                                "Db2 option `secmec` must be a str or int",
                            ));
                        }
                    }
                }
                "tls_enabled" => tls_enabled_kw = extract_bool_opt("tls_enabled", &val)?,
                "tls_profile" => {
                    if let Some(s) = extract_str_opt("tls_profile", &val)? {
                        tls_profile_kw = Some(parse_tls_profile_kwarg(&s)?);
                    }
                }
                "trust_server_certificate" => {
                    trust_server_certificate_kw =
                        extract_bool_opt("trust_server_certificate", &val)?
                }
                "ca_pem" => {
                    if let Some(bytes) = extract_bytes_opt("ca_pem", &val)? {
                        if bytes.is_empty() {
                            return Err(Db2Error::config("ca_pem must not be empty"));
                        }
                        ca_pem_kw = Some(bytes);
                    }
                }
                "server_name" => server_name_kw = extract_str_opt("server_name", &val)?,
                "krb_token" => {
                    if let Some(bytes) = extract_bytes_opt("krb_token", &val)? {
                        if bytes.is_empty() {
                            return Err(Db2Error::auth("GSSAPI static token must not be empty"));
                        }
                        krb_token_kw = Some(bytes);
                    }
                }
                "krb_principal" => krb_principal_kw = extract_str_opt("krb_principal", &val)?,
                "token_provider" => {
                    if !val.is_none() {
                        token_provider_kw = Some(build_token_provider(&val)?);
                    }
                }
                "connect_timeout_ms" => {
                    if let Some(v) = extract_i64_opt("connect_timeout_ms", &val)? {
                        let ms = u64::try_from(v)
                            .ok()
                            .filter(|&n| n > 0)
                            .ok_or_else(|| Db2Error::config("connect_timeout_ms must be >= 1"))?;
                        connect_timeout_ms_kw = Some(ms);
                    }
                }
                "query_timeout_ms" => {
                    if let Some(v) = extract_i64_opt("query_timeout_ms", &val)? {
                        let ms = u64::try_from(v)
                            .ok()
                            .filter(|&n| n > 0)
                            .ok_or_else(|| Db2Error::config("query_timeout_ms must be >= 1"))?;
                        query_timeout_ms_kw = Some(ms);
                    }
                }
                "pool_min_size" => {
                    if let Some(v) = extract_i64_opt("pool_min_size", &val)? {
                        let n = u32::try_from(v).map_err(|_| {
                            Db2Error::config("pool_min_size must be a non-negative integer")
                        })?;
                        pool_min_size_kw = Some(n);
                    }
                }
                "pool_max_size" => {
                    if let Some(v) = extract_i64_opt("pool_max_size", &val)? {
                        let n = u32::try_from(v)
                            .ok()
                            .filter(|&x| x >= 1)
                            .ok_or_else(|| Db2Error::config("pool_max_size must be >= 1"))?;
                        pool_max_size_kw = Some(n);
                    }
                }
                "statement_cache_capacity" => {
                    if let Some(v) = extract_i64_opt("statement_cache_capacity", &val)? {
                        let n = usize::try_from(v).map_err(|_| {
                            Db2Error::config(
                                "statement_cache_capacity must be a non-negative integer",
                            )
                        })?;
                        statement_cache_capacity_kw = Some(n);
                    }
                }
                "fetch_batch_size" => {
                    if let Some(v) = extract_i64_opt("fetch_batch_size", &val)? {
                        let n = usize::try_from(v)
                            .ok()
                            .filter(|&x| x >= 1)
                            .ok_or_else(|| Db2Error::config("fetch_batch_size must be >= 1"))?;
                        fetch_batch_size_kw = Some(n);
                    }
                }
                "lob_chunk_size" => {
                    if let Some(v) = extract_i64_opt("lob_chunk_size", &val)? {
                        let n = usize::try_from(v)
                            .ok()
                            .filter(|&x| x >= 1)
                            .ok_or_else(|| Db2Error::config("lob_chunk_size must be >= 1"))?;
                        lob_chunk_size_kw = Some(n);
                    }
                }
                "enable_lowercase_column_names" => {
                    enable_lowercase_column_names_kw =
                        extract_bool_opt("enable_lowercase_column_names", &val)?;
                }
                unknown => {
                    return Err(Db2Error::programming(format!(
                        "unknown Db2 configuration keyword `{unknown}`"
                    )));
                }
            }
        }
    }

    if krb_token_kw.is_some() && token_provider_kw.is_some() {
        return Err(Db2Error::config(
            "cannot specify both `krb_token` and `token_provider`",
        ));
    }

    let effective_dsn = dsn.or(dsn_from_kwargs.as_deref());
    let (mut cfg, dsn_forces_tls, dsn_had_port) = match effective_dsn {
        Some(raw) => {
            let trimmed = raw.trim();
            let forces_tls = trimmed
                .split_once("://")
                .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("db2s"));
            let had_port = url::Url::parse(trimmed)
                .ok()
                .and_then(|u| u.port())
                .is_some();
            (parse_db2_dsn_unvalidated(raw)?, forces_tls, had_port)
        }
        None => (default_unvalidated_config(), false, false),
    };

    if let Some(host) = host_kw {
        cfg.host = host;
    }
    if let Some(database) = database_kw {
        cfg.database = database;
    }
    if let Some(app_name) = application_name_kw
        && !app_name.is_empty()
    {
        cfg.application_name = app_name;
    }
    if let Some(schema) = current_schema_kw {
        cfg.current_schema = if schema.is_empty() {
            None
        } else {
            Some(schema)
        };
    }

    if let Some(sec) = security_kw {
        if dsn_forces_tls && matches!(sec, Db2SecurityMode::None | Db2SecurityMode::Kerberos) {
            return Err(Db2Error::config(
                "db2s:// requires TLS and refuses non-SSL `security` downgrade",
            ));
        }
        cfg.security = sec;
    }

    if let Some(tls_flag) = tls_enabled_kw {
        if dsn_forces_tls && !tls_flag {
            return Err(Db2Error::config(
                "db2s:// requires TLS and refuses plaintext downgrade (`tls_enabled=False`)",
            ));
        }
        if matches!(
            cfg.security,
            Db2SecurityMode::Ssl | Db2SecurityMode::KerberosSsl
        ) && !tls_flag
        {
            return Err(Db2Error::config(
                "security=SSL requires TLS and refuses `tls_enabled=False` downgrade",
            ));
        }
        cfg.tls_enabled = tls_flag;
    } else if matches!(
        cfg.security,
        Db2SecurityMode::Ssl | Db2SecurityMode::KerberosSsl
    ) {
        cfg.tls_enabled = true;
    }

    if let Some(port) = port_kw {
        cfg.port = port;
    } else if !dsn_had_port {
        cfg.port = if cfg.tls_enabled {
            DEFAULT_DB2_TLS_PORT
        } else {
            DEFAULT_DB2_PORT
        };
    }

    if let Some(profile) = tls_profile_kw {
        cfg.tls_profile = profile;
    }
    if let Some(trust) = trust_server_certificate_kw {
        cfg.trust_server_certificate = trust;
    }
    if let Some(ca) = ca_pem_kw {
        cfg.ca_pem = Some(ca);
    }
    if let Some(sn) = server_name_kw {
        cfg.server_name = if sn.is_empty() { None } else { Some(sn) };
    }
    if let Some(ms) = connect_timeout_ms_kw {
        cfg.connect_timeout_ms = ms;
    }
    if let Some(ms) = query_timeout_ms_kw {
        cfg.query_timeout_ms = ms;
    }
    if let Some(min_sz) = pool_min_size_kw {
        cfg.pool_min_size = min_sz;
    }
    if let Some(max_sz) = pool_max_size_kw {
        cfg.pool_max_size = max_sz;
    }
    if let Some(cap) = statement_cache_capacity_kw {
        cfg.statement_cache_capacity = cap;
    }
    if let Some(batch) = fetch_batch_size_kw {
        cfg.fetch_batch_size = batch;
    }
    if let Some(chunk) = lob_chunk_size_kw {
        cfg.lob_chunk_size = chunk;
    }
    if let Some(lowercase) = enable_lowercase_column_names_kw {
        cfg.enable_lowercase_column_names = lowercase;
    }

    if let Some(tok_bytes) = krb_token_kw {
        cfg.auth = Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Static(Arc::from(tok_bytes)),
            principal: krb_principal_kw,
        };
    } else if let Some(provider) = token_provider_kw {
        cfg.auth = Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Provider(provider),
            principal: krb_principal_kw,
        };
    } else if let Db2AuthMethod::Password {
        ref mut user,
        ref mut password,
        ref mut secmec,
    } = cfg.auth
    {
        if let Some(u) = user_kw {
            *user = u;
        }
        if let Some(p) = password_kw {
            *password = p;
        }
        if let Some(s) = secmec_kw {
            *secmec = s;
        }
    }

    if cfg.dsn.is_empty() {
        let scheme = if cfg.tls_enabled { "db2s" } else { "db2" };
        cfg.dsn = format!("{scheme}://{}:{}/{}", cfg.host, cfg.port, cfg.database);
    }

    cfg.validate()
}

/// Format a secret-redacted Python `__repr__` string omitting password, DSN userinfo, and tokens.
pub(crate) fn redacted_repr(class: &str, cfg: &Db2ClientConfig) -> String {
    format!(
        "{class}(host={:?}, port={}, database={:?}, security={:?}, tls_enabled={})",
        cfg.host,
        cfg.port,
        cfg.database,
        cfg.security.as_str(),
        if cfg.tls_enabled { "True" } else { "False" }
    )
}

/// Convert broker lease table counters to a Python `dict[str, int]`.
pub(crate) fn lease_stats_to_py(py: Python<'_>, broker: &Db2BrokerBackend) -> PyResult<Py<PyAny>> {
    let st = broker.lease_stats();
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

/// Convert broker statement cache counters to a Python `dict[str, int] | None`.
pub(crate) fn stmt_cache_stats_to_py(
    py: Python<'_>,
    broker: &Db2BrokerBackend,
) -> PyResult<Py<PyAny>> {
    let Some(st) = broker.statement_cache_stats() else {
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

/// Convert a [`Db2StatementOutcome`] into `(list[tuple], tuple[str, ...] | list[str])`.
pub(crate) fn outcome_to_rows_and_names(
    py: Python<'_>,
    outcome: &Db2StatementOutcome,
    list_names: bool,
) -> PyResult<Py<PyAny>> {
    let mut rows = Vec::with_capacity(outcome.rows.len());
    for row in &outcome.rows {
        rows.push(row_to_py_tuple(py, row)?);
    }
    let rows_list = PyList::new(py, rows)?;
    let col_names: Vec<&str> = outcome.columns.iter().map(|c| c.name.as_str()).collect();
    let cols_any: Bound<'_, PyAny> = if list_names {
        names_to_py_list(py, &col_names)?.into_any()
    } else {
        PyTuple::new(py, col_names)?.into_any()
    };
    Ok(PyTuple::new(py, [rows_list.into_any(), cols_any])?
        .into_any()
        .unbind())
}

struct Db2OutcomeWireEncoder<'a> {
    outcome: &'a Db2StatementOutcome,
}

impl RowWireEncoder for Db2OutcomeWireEncoder<'_> {
    fn column_names(&self) -> &[String] {
        &[]
    }

    fn column_count(&self) -> usize {
        self.outcome.columns.len()
    }

    fn column_name(&self, idx: usize) -> &str {
        self.outcome.columns[idx].name.as_str()
    }

    fn row_count(&self) -> usize {
        self.outcome.rows.len()
    }

    fn encode_row(&self, row_idx: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
        for (idx, cell) in self.outcome.rows[row_idx].iter().enumerate() {
            emit_db2_cell(cell, |wc| sink.write_cell(idx, wc))?;
        }
        Ok(())
    }
}

fn emit_db2_cell(
    cell: &Db2CellValue,
    write: impl FnOnce(WireCell<'_>) -> Result<(), String>,
) -> Result<(), String> {
    let text;
    let wc = match cell {
        Db2CellValue::Null => WireCell::Null,
        Db2CellValue::Bool(b) => WireCell::Bool(*b),
        Db2CellValue::Int64(v) => WireCell::I64(*v),
        Db2CellValue::Float64(v) => WireCell::F64(*v),
        Db2CellValue::Decimal(s) => WireCell::DecimalStr(s),
        Db2CellValue::String(s) => WireCell::Str(s),
        Db2CellValue::Bytes(b) => WireCell::Bytes(b),
        Db2CellValue::Date(d) => {
            text = d.format("%Y-%m-%d").to_string();
            WireCell::DateIso(&text)
        }
        Db2CellValue::Time(t) => {
            text = t.format("%H:%M:%S%.f").to_string();
            WireCell::DateIso(&text)
        }
        Db2CellValue::Timestamp(ts) => {
            text = ts.format("%Y-%m-%dT%H:%M:%S%.f").to_string();
            WireCell::DateIso(&text)
        }
        Db2CellValue::Lob(_) => {
            return Err("Unmaterialized Db2 progressive LOB cannot be wire-encoded".to_owned());
        }
    };
    write(wc)
}

pub(crate) fn encode_db2_wire(outcome: &Db2StatementOutcome, query: WireQuery) -> WireResult {
    let row_count = if outcome.columns.is_empty() {
        outcome.rowcount.max(0) as u64
    } else {
        outcome.rows.len() as u64
    };
    let encoder = Db2OutcomeWireEncoder { outcome };
    encode_wire_result(&encoder, row_count, query, || {
        extract_raw_json_value(
            outcome.columns.len(),
            &outcome.rows,
            |row| row.first(),
            |cell| match cell {
                Db2CellValue::String(s) => Some(s.as_str()),
                _ => None,
            },
            |cell, out| emit_db2_cell(cell, |c| write_json_cell(out, c)),
        )
    })
}

/// Convert a [`Db2StatementOutcome`] into `list[dict[str, Any]]`.
pub(crate) fn outcome_to_dicts(
    py: Python<'_>,
    outcome: &Db2StatementOutcome,
) -> PyResult<Py<PyAny>> {
    rows_to_py_dicts(py, &outcome.columns, &outcome.rows)
}

/// Extract the first column of the first row from `outcome` and convert to Python, raising
/// `NotFoundError` when empty.
pub(crate) fn outcome_to_first_scalar(
    py: Python<'_>,
    outcome: Db2StatementOutcome,
) -> PyResult<Py<PyAny>> {
    let cell = extract_first_scalar(outcome).map_err(|err| db2_error_to_py(py, err))?;
    cell_to_py(py, &cell)
}

/// Convert `(rowcount, lastrowid)` into a Python 2-tuple `(int, int | None)`.
pub(crate) fn dml_pair_to_py(
    py: Python<'_>,
    rowcount: i64,
    lastrowid: Option<i64>,
) -> PyResult<Py<PyAny>> {
    let rc_obj = rowcount.into_pyobject(py)?.into_any().unbind();
    let id_obj = match lastrowid {
        Some(id) => id.into_pyobject(py)?.into_any().unbind(),
        None => py.None(),
    };
    Ok(PyTuple::new(py, [rc_obj, id_obj])?.into_any().unbind())
}

/// Wrap an unregistered [`ShmArrowBatchPart`] into a canonical `vertebra._vertebra.ArrowCursor`.
pub(crate) fn arrow_part_to_py_cursor(
    py: Python<'_>,
    part: ShmArrowBatchPart,
) -> PyResult<Py<PyAny>> {
    let (shm_name, byte_len, row_count, region) = part;
    construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region)
}

/// Shared client state backing both `SyncDB2Client` and `AsyncDB2Client`.
pub(crate) struct Db2ClientCore {
    pub(crate) config: Arc<Db2ClientConfig>,
    pub(crate) secrets: Arc<Db2StagedSecrets>,
    pub(crate) conn: SharedConnection,
    pub(crate) cancel_slot: SharedCancelSlot,
    pub(crate) in_transaction: Arc<AtomicBool>,
    pub(crate) closed: Arc<AtomicBool>,
    pub(crate) stream_active: Arc<AtomicBool>,
    pub(crate) is_pooled: bool,
    pub(crate) broker: Db2BrokerBackend,
    pub(crate) lease: LeaseSlot,
}

impl Db2ClientCore {
    /// Stage secrets, initialize broker telemetry, and build a standalone (unconnected) client core.
    pub(crate) fn new_standalone(cfg: Db2ClientConfig) -> Result<Arc<Self>, Db2Error> {
        let secrets = Db2StagedSecrets::stage(&cfg)?;
        let stmt_cap = u32::try_from(cfg.statement_cache_capacity).unwrap_or(512);
        let broker = Db2BrokerBackend::new(cfg.pool_max_size.max(1), 0, stmt_cap)?;
        Ok(Arc::new(Self {
            config: Arc::new(cfg),
            secrets,
            conn: Arc::new(tokio::sync::Mutex::new(None)),
            cancel_slot: Arc::new(Mutex::new(None)),
            in_transaction: Arc::new(AtomicBool::new(false)),
            closed: Arc::new(AtomicBool::new(false)),
            stream_active: Arc::new(AtomicBool::new(false)),
            is_pooled: false,
            broker,
            lease: LeaseSlot::new(),
        }))
    }

    /// Wrap an already-acquired [`Db2OwnedConn::Pooled`] connection inside a client core.
    pub(crate) fn from_pooled(
        config: Arc<Db2ClientConfig>,
        secrets: Arc<Db2StagedSecrets>,
        pooled: crate::pool::PooledDb2Connection,
    ) -> Arc<Self> {
        let cancel_handle = pooled.cancel.clone();
        let in_tx = pooled.in_transaction;
        let stmt_cap = u32::try_from(config.statement_cache_capacity).unwrap_or(512);
        let broker = Db2BrokerBackend::new(config.pool_max_size.max(1), 0, stmt_cap)
            .unwrap_or_else(|_| Db2BrokerBackend::new_capsule_backend());
        Arc::new(Self {
            config,
            secrets,
            conn: Arc::new(tokio::sync::Mutex::new(Some(Db2OwnedConn::Pooled(pooled)))),
            cancel_slot: Arc::new(Mutex::new(Some(cancel_handle))),
            in_transaction: Arc::new(AtomicBool::new(in_tx)),
            closed: Arc::new(AtomicBool::new(false)),
            stream_active: Arc::new(AtomicBool::new(false)),
            is_pooled: true,
            broker,
            lease: LeaseSlot::new(),
        })
    }

    pub(crate) fn check_usable(&self) -> Result<(), Db2Error> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Db2Error::config("client is closed"));
        }
        if self.stream_active.load(Ordering::Acquire) {
            return Err(Db2Error::config("stream in progress"));
        }
        Ok(())
    }

    pub(crate) fn cancel_supported(&self) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        lock_state(&self.cancel_slot)
            .as_ref()
            .is_some_and(crate::transport::Db2CancelHandle::is_supported)
    }

    pub(crate) fn cancel(&self) -> Result<(), Db2Error> {
        if self.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        let handle = lock_state(&self.cancel_slot).clone();
        match handle {
            Some(h) => h.cancel(),
            None => Err(Db2Error::not_supported(
                "Db2 server did not provide an RDB interrupt token; cancel is not supported",
            )),
        }
    }

    pub(crate) fn cancel_callback(self: &Arc<Self>) -> impl FnOnce() + Send + 'static {
        let slot = Arc::clone(&self.cancel_slot);
        move || {
            let handle = lock_state(&slot).clone();
            if let Some(h) = handle {
                let _ = h.cancel();
            }
        }
    }

    pub(crate) async fn ensure_connected_guard<'a>(
        &'a self,
        guard: &mut tokio::sync::MutexGuard<'a, Option<Db2OwnedConn>>,
    ) -> Result<(), Db2Error> {
        self.check_usable()?;
        if guard.is_some() {
            return Ok(());
        }
        if self.is_pooled {
            return Err(Db2Error::config("client is closed"));
        }
        let conn = Db2Connection::open(Arc::clone(&self.config), Arc::clone(&self.secrets)).await?;
        let cancel_handle = conn.cancel.clone();
        self.in_transaction
            .store(conn.in_transaction, Ordering::Release);
        *lock_state(&self.cancel_slot) = Some(cancel_handle);
        **guard = Some(Db2OwnedConn::Direct(conn));
        Ok(())
    }

    pub(crate) async fn connect_async(self: Arc<Self>) -> Result<(), Db2Error> {
        self.check_usable()?;
        let mut guard = self.conn.lock().await;
        if let Some(ref owned) = *guard {
            if !owned.broken && !owned.is_upstream_closed() {
                return Ok(());
            }
            if self.is_pooled {
                return Err(Db2Error::connection_failure(
                    "pooled Db2 connection is closed",
                ));
            }
            if let Some(old) = guard.take() {
                old.release_or_close().await;
            }
            *lock_state(&self.cancel_slot) = None;
            self.in_transaction.store(false, Ordering::Release);
        }
        self.ensure_connected_guard(&mut guard).await
    }

    pub(crate) async fn ping_async(self: Arc<Self>) -> Result<bool, Db2Error> {
        self.check_usable()?;
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        owned.ping().await?;
        Ok(true)
    }

    pub(crate) async fn close_async(self: Arc<Self>) -> Result<(), Db2Error> {
        self.closed.store(true, Ordering::Release);
        if let Some(handle) = lock_state(&self.cancel_slot).take() {
            handle.mark_closed();
        }
        self.in_transaction.store(false, Ordering::Release);
        let taken = {
            let mut guard = self.conn.lock().await;
            guard.take()
        };
        if let Some(owned) = taken {
            owned.release_or_close().await;
        }
        Ok(())
    }

    pub(crate) async fn run_statement_async(
        self: Arc<Self>,
        sql: String,
        params: Vec<Db2Param>,
    ) -> Result<Db2StatementOutcome, Db2Error> {
        self.run_statement_inner(sql, params, false).await
    }

    pub(crate) async fn run_statement_materializing_lobs_async(
        self: Arc<Self>,
        sql: String,
        params: Vec<Db2Param>,
    ) -> Result<Db2StatementOutcome, Db2Error> {
        self.run_statement_inner(sql, params, true).await
    }

    async fn run_statement_inner(
        self: Arc<Self>,
        sql: String,
        params: Vec<Db2Param>,
        materialize_lobs: bool,
    ) -> Result<Db2StatementOutcome, Db2Error> {
        self.check_usable()?;
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        let res = if materialize_lobs {
            Db2StatementRunner::run_statement_materializing_lobs(owned, &sql, &params, false).await
        } else {
            Db2StatementRunner::run_statement(owned, &sql, &params, false).await
        };
        self.in_transaction
            .store(owned.in_transaction, Ordering::Release);
        res
    }

    pub(crate) async fn run_dml_async(
        self: Arc<Self>,
        sql: String,
        params: Vec<Db2Param>,
    ) -> Result<(i64, Option<i64>), Db2Error> {
        self.check_usable()?;
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        let res = Db2StatementRunner::run_dml(owned, &sql, &params, false).await;
        self.in_transaction
            .store(owned.in_transaction, Ordering::Release);
        res
    }

    pub(crate) async fn run_many_async(
        self: Arc<Self>,
        sql: String,
        param_sets: Vec<Vec<Db2Param>>,
    ) -> Result<i64, Db2Error> {
        self.check_usable()?;
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        let res = Db2StatementRunner::run_many(owned, &sql, &param_sets, false).await;
        self.in_transaction
            .store(owned.in_transaction, Ordering::Release);
        res
    }

    pub(crate) async fn begin_async(
        self: Arc<Self>,
        isolation_level: Option<String>,
    ) -> Result<(), Db2Error> {
        self.check_usable()?;
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        let res = owned.begin(isolation_level.as_deref()).await;
        self.in_transaction
            .store(owned.in_transaction, Ordering::Release);
        res
    }

    pub(crate) async fn commit_async(self: Arc<Self>) -> Result<(), Db2Error> {
        self.check_usable()?;
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        let res = owned.commit().await;
        self.in_transaction
            .store(owned.in_transaction, Ordering::Release);
        res
    }

    pub(crate) async fn rollback_async(self: Arc<Self>) -> Result<(), Db2Error> {
        self.check_usable()?;
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        let res = owned.rollback().await;
        self.in_transaction
            .store(owned.in_transaction, Ordering::Release);
        res
    }

    pub(crate) async fn savepoint_async(self: Arc<Self>, name: String) -> Result<(), Db2Error> {
        self.check_usable()?;
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        owned.savepoint(&name).await
    }

    pub(crate) async fn rollback_to_savepoint_async(
        self: Arc<Self>,
        name: String,
    ) -> Result<(), Db2Error> {
        self.check_usable()?;
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        owned.rollback_to_savepoint(&name).await
    }

    pub(crate) async fn release_savepoint_async(
        self: Arc<Self>,
        name: String,
    ) -> Result<(), Db2Error> {
        self.check_usable()?;
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        owned.release_savepoint(&name).await
    }

    pub(crate) async fn select_to_arrow_async(
        self: Arc<Self>,
        sql: String,
        params: Vec<Db2Param>,
    ) -> Result<ShmArrowBatchPart, Db2Error> {
        self.check_usable()?;
        let chunk_rows = self.config.fetch_batch_size;
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        let res = run_to_arrow_shm(owned, &sql, &params, chunk_rows).await;
        self.in_transaction
            .store(owned.in_transaction, Ordering::Release);
        res
    }

    pub(crate) async fn take_conn_for_stream(self: &Arc<Self>) -> Result<Db2OwnedConn, Db2Error> {
        self.check_usable()?;
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        if self
            .stream_active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(Db2Error::config("stream in progress"));
        }
        match guard.take() {
            Some(owned) => Ok(owned),
            None => {
                self.stream_active.store(false, Ordering::Release);
                Err(Db2Error::config("client is closed"))
            }
        }
    }

    pub(crate) async fn open_arrow_stream_async(
        self: Arc<Self>,
        sql: String,
        params: Vec<Db2Param>,
        batch_size: usize,
    ) -> Result<Db2ArrowBatchChannel, Db2Error> {
        let owned = self.take_conn_for_stream().await?;
        match open_arrow_batch_stream(owned, sql, params, batch_size).await {
            Ok(channel) => Ok(channel),
            Err(err) => {
                self.finish_stream_without_conn();
                Err(err)
            }
        }
    }

    pub(crate) async fn open_lob_stream_async(
        self: Arc<Self>,
        sql: String,
        params: Vec<Db2Param>,
        column_index: usize,
    ) -> Result<Db2LobChannel, Db2Error> {
        let owned = self.take_conn_for_stream().await?;
        match open_lob_stream(owned, sql, params, column_index).await {
            Ok(channel) => Ok(channel),
            Err(err) => {
                self.finish_stream_without_conn();
                Err(err)
            }
        }
    }

    pub(crate) async fn reattach_stream_conn(&self, conn: Option<Db2OwnedConn>) {
        match conn {
            Some(owned) => {
                if self.closed.load(Ordering::Acquire) {
                    self.stream_active.store(false, Ordering::Release);
                    owned.release_or_close().await;
                } else {
                    let cancel_handle = owned.cancel.clone();
                    self.in_transaction
                        .store(owned.in_transaction, Ordering::Release);
                    *lock_state(&self.cancel_slot) = Some(cancel_handle);
                    let mut guard = self.conn.lock().await;
                    *guard = Some(owned);
                    drop(guard);
                    self.stream_active.store(false, Ordering::Release);
                }
            }
            None => {
                self.finish_stream_without_conn();
            }
        }
    }

    pub(crate) fn finish_stream_without_conn(&self) {
        *lock_state(&self.cancel_slot) = None;
        self.in_transaction.store(false, Ordering::Release);
        self.stream_active.store(false, Ordering::Release);
    }

    pub(crate) fn reattach_stream_conn_sync_drop(self: &Arc<Self>, conn: Option<Db2OwnedConn>) {
        match conn {
            Some(owned) => {
                if self.closed.load(Ordering::Acquire) {
                    self.stream_active.store(false, Ordering::Release);
                    drop(owned);
                    return;
                }
                if let Ok(mut guard) = self.conn.try_lock() {
                    let cancel_handle = owned.cancel.clone();
                    self.in_transaction
                        .store(owned.in_transaction, Ordering::Release);
                    *lock_state(&self.cancel_slot) = Some(cancel_handle);
                    *guard = Some(owned);
                    drop(guard);
                    self.stream_active.store(false, Ordering::Release);
                } else {
                    let core = Arc::clone(self);
                    db_runtime_handle().spawn(async move {
                        core.reattach_stream_conn(Some(owned)).await;
                    });
                }
            }
            None => {
                self.finish_stream_without_conn();
            }
        }
    }
}

/// Shared async cleanup helper returning a stream's recovered connection either to its owning
/// client or back to the connection pool.
pub(crate) async fn finish_stream_owner(
    owner: Option<Arc<Db2ClientCore>>,
    conn: Option<Db2OwnedConn>,
) {
    match owner {
        Some(client) => client.reattach_stream_conn(conn).await,
        None => {
            if let Some(owned) = conn {
                owned.release_or_close().await;
            }
        }
    }
}

/// Synchronous `Drop` helper returning a stream's recovered connection without blocking.
pub(crate) fn finish_stream_owner_on_drop(
    owner: Option<Arc<Db2ClientCore>>,
    conn: Option<Db2OwnedConn>,
) {
    match owner {
        Some(client) => client.reattach_stream_conn_sync_drop(conn),
        None => {
            drop(conn);
        }
    }
}

pub(crate) fn parse_lob_read_size(size: Option<i64>) -> Result<Option<usize>, Db2Error> {
    match size {
        None => Ok(None),
        Some(n) if n <= 0 => Err(Db2Error::programming(
            "read size must be a positive integer",
        )),
        Some(n) => Ok(Some(usize::try_from(n).unwrap_or(usize::MAX))),
    }
}

pub(crate) struct LobReaderInner {
    channel: Option<Db2LobChannel>,
    leftover: Vec<u8>,
    owner: Option<Arc<Db2ClientCore>>,
}

impl LobReaderInner {
    pub(crate) fn new(channel: Db2LobChannel, owner: Option<Arc<Db2ClientCore>>) -> Self {
        Self {
            channel: Some(channel),
            leftover: Vec::new(),
            owner,
        }
    }

    pub(crate) async fn read_chunk_async(
        state: Arc<tokio::sync::Mutex<Self>>,
        size: Option<usize>,
    ) -> Result<Vec<u8>, Db2Error> {
        let mut guard = state.lock().await;
        match size {
            None => {
                if !guard.leftover.is_empty() {
                    return Ok(std::mem::take(&mut guard.leftover));
                }
                let next = match guard.channel.as_mut() {
                    Some(chan) => chan.next_chunk().await,
                    None => return Ok(Vec::new()),
                };
                match next {
                    Ok(Some(chunk)) => Ok(chunk),
                    Ok(None) => {
                        let owner = guard.owner.take();
                        let conn = match guard.channel.take() {
                            Some(mut chan) => chan.close_async().await,
                            None => None,
                        };
                        drop(guard);
                        finish_stream_owner(owner, conn).await;
                        Ok(Vec::new())
                    }
                    Err(err) => {
                        let owner = guard.owner.take();
                        let conn = match guard.channel.take() {
                            Some(mut chan) => chan.close_async().await,
                            None => None,
                        };
                        drop(guard);
                        finish_stream_owner(owner, conn).await;
                        Err(err)
                    }
                }
            }
            Some(target) => {
                let mut out = Vec::with_capacity(target.min(65_536));
                if !guard.leftover.is_empty() {
                    if guard.leftover.len() <= target {
                        out.extend_from_slice(&guard.leftover);
                        guard.leftover.clear();
                    } else {
                        out.extend_from_slice(&guard.leftover[..target]);
                        guard.leftover.drain(..target);
                        return Ok(out);
                    }
                }
                while out.len() < target {
                    let next = match guard.channel.as_mut() {
                        Some(chan) => chan.next_chunk().await,
                        None => break,
                    };
                    match next {
                        Ok(Some(chunk)) => {
                            let need = target - out.len();
                            if chunk.len() <= need {
                                out.extend_from_slice(&chunk);
                            } else {
                                out.extend_from_slice(&chunk[..need]);
                                guard.leftover.extend_from_slice(&chunk[need..]);
                                break;
                            }
                        }
                        Ok(None) => {
                            let owner = guard.owner.take();
                            let conn = match guard.channel.take() {
                                Some(mut chan) => chan.close_async().await,
                                None => None,
                            };
                            drop(guard);
                            finish_stream_owner(owner, conn).await;
                            break;
                        }
                        Err(err) => {
                            let owner = guard.owner.take();
                            let conn = match guard.channel.take() {
                                Some(mut chan) => chan.close_async().await,
                                None => None,
                            };
                            drop(guard);
                            finish_stream_owner(owner, conn).await;
                            return Err(err);
                        }
                    }
                }
                Ok(out)
            }
        }
    }

    pub(crate) async fn close_async(state: Arc<tokio::sync::Mutex<Self>>) {
        let mut guard = state.lock().await;
        guard.leftover.clear();
        let owner = guard.owner.take();
        let conn = match guard.channel.take() {
            Some(mut chan) => chan.close_async().await,
            None => None,
        };
        drop(guard);
        finish_stream_owner(owner, conn).await;
    }

    pub(crate) fn drop_state(closed: &AtomicBool, state: &Arc<tokio::sync::Mutex<Self>>) {
        closed.store(true, Ordering::Release);
        if let Ok(mut guard) = state.try_lock() {
            guard.leftover.clear();
            let owner = guard.owner.take();
            let conn = guard.channel.take().and_then(|mut chan| chan.close());
            drop(guard);
            finish_stream_owner_on_drop(owner, conn);
        } else {
            let state = Arc::clone(state);
            db_runtime_handle().spawn(async move {
                Self::close_async(state).await;
            });
        }
    }
}

pub(crate) struct ArrowStreamInner {
    channel: Option<Db2ArrowBatchChannel>,
    owner: Option<Arc<Db2ClientCore>>,
}

impl ArrowStreamInner {
    pub(crate) fn new(channel: Db2ArrowBatchChannel, owner: Option<Arc<Db2ClientCore>>) -> Self {
        Self {
            channel: Some(channel),
            owner,
        }
    }

    pub(crate) async fn next_batch_async(
        state: Arc<tokio::sync::Mutex<Self>>,
        closed: Arc<AtomicBool>,
    ) -> Result<Option<ShmArrowBatchPart>, Db2Error> {
        let mut guard = state.lock().await;
        let next = match guard.channel.as_mut() {
            Some(chan) => chan.next_batch().await,
            None => Ok(None),
        };
        match next {
            Ok(Some(part)) => Ok(Some(part)),
            Ok(None) => {
                closed.store(true, Ordering::Release);
                let owner = guard.owner.take();
                let conn = match guard.channel.take() {
                    Some(mut chan) => chan.close_async().await,
                    None => None,
                };
                drop(guard);
                finish_stream_owner(owner, conn).await;
                Ok(None)
            }
            Err(err) => {
                closed.store(true, Ordering::Release);
                let owner = guard.owner.take();
                let conn = match guard.channel.take() {
                    Some(mut chan) => chan.close_async().await,
                    None => None,
                };
                drop(guard);
                finish_stream_owner(owner, conn).await;
                Err(err)
            }
        }
    }

    pub(crate) async fn close_async(state: Arc<tokio::sync::Mutex<Self>>) {
        let mut guard = state.lock().await;
        let owner = guard.owner.take();
        let conn = match guard.channel.take() {
            Some(mut chan) => chan.close_async().await,
            None => None,
        };
        drop(guard);
        finish_stream_owner(owner, conn).await;
    }

    pub(crate) fn drop_state(closed: &AtomicBool, state: &Arc<tokio::sync::Mutex<Self>>) {
        closed.store(true, Ordering::Release);
        if let Ok(mut guard) = state.try_lock() {
            let owner = guard.owner.take();
            let conn = guard.channel.take().and_then(|mut chan| chan.close());
            drop(guard);
            finish_stream_owner_on_drop(owner, conn);
        } else {
            let state = Arc::clone(state);
            db_runtime_handle().spawn(async move {
                Self::close_async(state).await;
            });
        }
    }
}

macro_rules! impl_db2_lob_reader_pymethods {
    ($ty:ty, { $($extra:tt)* }) => {
        #[pymethods]
        impl $ty {
            #[getter]
            fn is_binary(&self) -> bool {
                self.is_binary
            }

            #[getter]
            fn total_length(&self) -> Option<u64> {
                Some(self.total_length)
            }

            #[getter]
            fn closed(&self) -> bool {
                self.closed.load(std::sync::atomic::Ordering::Acquire)
            }

            $($extra)*
        }
    };
}

macro_rules! impl_db2_arrow_stream_pymethods {
    ($ty:ty, { $($extra:tt)* }) => {
        #[pymethods]
        impl $ty {
            #[getter]
            fn closed(&self) -> bool {
                self.closed.load(std::sync::atomic::Ordering::Acquire)
            }

            $($extra)*
        }
    };
}

macro_rules! impl_db2_client_pymethods {
    (
        $ty:ty,
        repr = $repr_name:literal,
        cursor = $cursor_ty:ty,
        { $($extra:tt)* }
    ) => {
        #[pymethods]
        impl $ty {
            #[new]
            #[pyo3(
                signature = (dsn = None, **kwargs),
                text_signature = "(dsn=None, *, host=None, port=None, database=None, user=None, password=None, application_name=None, current_schema=None, security=None, secmec=None, tls_enabled=None, tls_profile=None, trust_server_certificate=None, ca_pem=None, server_name=None, krb_token=None, krb_principal=None, token_provider=None, connect_timeout_ms=None, query_timeout_ms=None, pool_min_size=None, pool_max_size=None, statement_cache_capacity=None, fetch_batch_size=None, lob_chunk_size=None, enable_lowercase_column_names=None)"
            )]
            fn new(
                py: pyo3::Python<'_>,
                dsn: Option<&str>,
                kwargs: Option<&pyo3::Bound<'_, pyo3::types::PyDict>>,
            ) -> pyo3::PyResult<Self> {
                let cfg = crate::py_common::build_config_from_kwargs(dsn, kwargs)
                    .map_err(|e| crate::errors::db2_error_to_py(py, e))?;
                let core = crate::py_common::Db2ClientCore::new_standalone(cfg)
                    .map_err(|e| crate::errors::db2_error_to_py(py, e))?;
                Ok(Self { core })
            }

            #[getter]
            fn dsn(&self) -> &str {
                &self.core.config.dsn
            }

            #[getter]
            fn host(&self) -> &str {
                &self.core.config.host
            }

            #[getter]
            fn port(&self) -> u16 {
                self.core.config.port
            }

            #[getter]
            fn database(&self) -> &str {
                &self.core.config.database
            }

            #[getter]
            fn application_name(&self) -> &str {
                &self.core.config.application_name
            }

            #[getter]
            fn security(&self) -> &str {
                self.core.config.security.as_str()
            }

            #[getter]
            fn tls_enabled(&self) -> bool {
                self.core.config.tls_enabled
            }

            #[getter]
            fn tls_profile(&self) -> &str {
                self.core.config.tls_profile.as_str()
            }

            #[getter]
            fn in_transaction(&self) -> bool {
                self.core.in_transaction.load(std::sync::atomic::Ordering::Acquire)
            }

            #[getter]
            fn closed(&self) -> bool {
                self.core.closed.load(std::sync::atomic::Ordering::Acquire)
            }

            #[getter]
            fn cancel_supported(&self) -> bool {
                self.core.cancel_supported()
            }

            #[getter]
            fn enable_lowercase_column_names(&self) -> bool {
                self.core.config.enable_lowercase_column_names
            }

            fn __repr__(&self) -> String {
                crate::py_common::redacted_repr($repr_name, &self.core.config)
            }

            fn attach_lease(
                &self,
                py: pyo3::Python<'_>,
                release: pyo3::Py<pyo3::PyAny>,
            ) -> pyo3::PyResult<()> {
                if !release.bind(py).is_callable() {
                    return Err(crate::errors::db2_error_to_py(
                        py,
                        crate::errors::Db2Error::programming(
                            "lease release callback must be callable",
                        ),
                    ));
                }
                self.core
                    .lease
                    .attach(py, crate::py_common::LeaseGuard::new(release));
                Ok(())
            }

            fn release_lease(&self, py: pyo3::Python<'_>) {
                self.core.lease.release(py);
            }

            fn cancel(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
                self.core
                    .cancel()
                    .map_err(|err| crate::errors::db2_error_to_py(py, err))
            }

            #[pyo3(signature = (*, lazy_begin = false))]
            fn cursor(&self, py: pyo3::Python<'_>, lazy_begin: bool) -> pyo3::PyResult<$cursor_ty> {
                self.core
                    .check_usable()
                    .map_err(|err| crate::errors::db2_error_to_py(py, err))?;
                Ok(<$cursor_ty>::new(
                    std::sync::Arc::clone(&self.core.conn),
                    std::sync::Arc::clone(&self.core.config),
                    std::sync::Arc::clone(&self.core.secrets),
                    std::sync::Arc::clone(&self.core.cancel_slot),
                    std::sync::Arc::clone(&self.core.in_transaction),
                    std::sync::Arc::clone(&self.core.closed),
                    std::sync::Arc::clone(&self.core.stream_active),
                    self.core.is_pooled,
                    lazy_begin,
                ))
            }

            #[pyo3(signature = (sql, params = None, *, status = 200))]
            fn fetch_json_bytes(
                &self,
                py: pyo3::Python<'_>,
                sql: &str,
                params: Option<&pyo3::Bound<'_, pyo3::PyAny>>,
                status: i64,
            ) -> pyo3::PyResult<pyo3::Py<pyo3::PyAny>> {
                self.fetch_wire(
                    py,
                    sql,
                    params,
                    status,
                    vertebra_db::wire_encode::WireQuery::Rows(
                        vertebra_db::wire_encode::WireOutputFormat::JsonBytes,
                    ),
                )
            }

            #[pyo3(signature = (sql, params = None, *, status = 200))]
            fn fetch_msgpack_bytes(
                &self,
                py: pyo3::Python<'_>,
                sql: &str,
                params: Option<&pyo3::Bound<'_, pyo3::PyAny>>,
                status: i64,
            ) -> pyo3::PyResult<pyo3::Py<pyo3::PyAny>> {
                self.fetch_wire(
                    py,
                    sql,
                    params,
                    status,
                    vertebra_db::wire_encode::WireQuery::Rows(
                        vertebra_db::wire_encode::WireOutputFormat::MsgPackBytes,
                    ),
                )
            }

            #[pyo3(signature = (sql, params = None, *, status = 200))]
            fn fetch_raw_json_value(
                &self,
                py: pyo3::Python<'_>,
                sql: &str,
                params: Option<&pyo3::Bound<'_, pyo3::PyAny>>,
                status: i64,
            ) -> pyo3::PyResult<pyo3::Py<pyo3::PyAny>> {
                self.fetch_wire(
                    py,
                    sql,
                    params,
                    status,
                    vertebra_db::wire_encode::WireQuery::JsonValue,
                )
            }

            fn lease_stats(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<pyo3::Py<pyo3::PyAny>> {
                crate::py_common::lease_stats_to_py(py, &self.core.broker)
            }

            fn statement_cache_stats(
                &self,
                py: pyo3::Python<'_>,
            ) -> pyo3::PyResult<pyo3::Py<pyo3::PyAny>> {
                crate::py_common::stmt_cache_stats_to_py(py, &self.core.broker)
            }

            $($extra)*
        }
    };
}

pub(crate) use impl_db2_arrow_stream_pymethods;
pub(crate) use impl_db2_client_pymethods;
pub(crate) use impl_db2_lob_reader_pymethods;

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pyo3::types::{PyByteArray, PyCFunction, PyDict, PyTuple};

    use super::*;
    use crate::errors::Db2ErrorKind;

    #[test]
    fn test_kwargs_override_dsn() {
        Python::initialize();
        Python::attach(|py| {
            let kwargs = PyDict::new(py);
            kwargs.set_item("port", 50010_i64).expect("set port");
            let cfg = build_config_from_kwargs(
                Some("db2://db2inst1:secret@127.0.0.1:50000/SAMPLE"),
                Some(&kwargs),
            )
            .expect("build cfg");
            assert_eq!(cfg.port, 50010);
            assert_eq!(cfg.database, "SAMPLE");
        });
    }

    #[test]
    fn test_unknown_kwarg_raises_programming_error() {
        Python::initialize();
        Python::attach(|py| {
            let kwargs = PyDict::new(py);
            kwargs.set_item("foo", 1_i64).expect("set foo");
            let err = build_config_from_kwargs(
                Some("db2://db2inst1:pw@127.0.0.1:50000/SAMPLE"),
                Some(&kwargs),
            )
            .expect_err("unknown kwarg");
            assert_eq!(err.kind, Db2ErrorKind::Programming);
        });
    }

    #[test]
    fn test_static_token_uses_py_bytes_and_forces_single_slot_pool() {
        Python::initialize();
        Python::attach(|py| {
            let kwargs = PyDict::new(py);
            let ba = PyByteArray::new(py, b"t");
            kwargs.set_item("krb_token", ba).expect("set krb_token");
            kwargs
                .set_item("pool_max_size", 5_i64)
                .expect("set pool_max_size");
            let cfg = build_config_from_kwargs(Some("db2://127.0.0.1:50000/SAMPLE"), Some(&kwargs))
                .expect("build static token cfg");
            assert_eq!(cfg.pool_max_size, 1);
            assert_eq!(cfg.security, Db2SecurityMode::Kerberos);
            match &cfg.auth {
                Db2AuthMethod::Gssapi {
                    token: Db2TokenSource::Static(bytes),
                    ..
                } => assert_eq!(bytes.as_ref(), b"t"),
                _ => panic!("expected static GSSAPI auth"),
            }
        });
    }

    #[test]
    fn test_provider_token_and_bad_provider_result() {
        Python::initialize();
        Python::attach(|py| {
            let good_fn = py
                .eval(&CString::new("lambda: b't'").expect("c"), None, None)
                .expect("eval");
            let kwargs = PyDict::new(py);
            kwargs
                .set_item("token_provider", good_fn)
                .expect("set provider");
            let cfg = build_config_from_kwargs(Some("db2://127.0.0.1:50000/SAMPLE"), Some(&kwargs))
                .expect("build provider cfg");
            match &cfg.auth {
                Db2AuthMethod::Gssapi {
                    token: Db2TokenSource::Provider(provider),
                    ..
                } => {
                    assert_eq!(provider().expect("call provider"), b"t".to_vec());
                }
                _ => panic!("expected provider GSSAPI auth"),
            }

            let bad_fn = py
                .eval(&CString::new("lambda: 'x'").expect("c"), None, None)
                .expect("eval");
            let bad_kwargs = PyDict::new(py);
            bad_kwargs
                .set_item("token_provider", bad_fn)
                .expect("set bad provider");
            let bad_cfg =
                build_config_from_kwargs(Some("db2://127.0.0.1:50000/SAMPLE"), Some(&bad_kwargs))
                    .expect("build bad provider cfg");
            match &bad_cfg.auth {
                Db2AuthMethod::Gssapi {
                    token: Db2TokenSource::Provider(provider),
                    ..
                } => {
                    let err = provider().expect_err("non-bytes must fail");
                    assert_eq!(err.kind, Db2ErrorKind::Interface);
                    assert!(err.message.contains("bytes"));
                }
                _ => panic!("expected provider GSSAPI auth"),
            }
        });
    }

    #[test]
    fn test_both_token_forms_rejected() {
        Python::initialize();
        Python::attach(|py| {
            let fn_obj = py
                .eval(&CString::new("lambda: b't'").expect("c"), None, None)
                .expect("eval");
            let kwargs = PyDict::new(py);
            kwargs.set_item("krb_token", b"t".as_slice()).expect("tok");
            kwargs.set_item("token_provider", fn_obj).expect("prov");
            let err = build_config_from_kwargs(Some("db2://127.0.0.1:50000/SAMPLE"), Some(&kwargs))
                .expect_err("both token forms");
            assert_eq!(err.kind, Db2ErrorKind::Interface);
        });
    }

    #[test]
    fn test_lease_slot_single_release_on_release_and_drop() {
        Python::initialize();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_cb = Arc::clone(&calls);
        Python::attach(|py| {
            let cb =
                PyCFunction::new_closure(py, None, None, move |_args: &Bound<'_, PyTuple>, _| {
                    calls_cb.fetch_add(1, Ordering::SeqCst);
                    Ok::<(), PyErr>(())
                })
                .expect("cb")
                .into_any()
                .unbind();
            let slot = LeaseSlot::new();
            slot.attach(py, LeaseGuard::new(cb));
            assert!(slot.is_held());
            slot.release(py);
            assert!(!slot.is_held());
            slot.release(py);
            drop(slot);
        });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_redacted_repr_omits_password_and_token() {
        Python::initialize();
        Python::attach(|py| {
            let pwd_cfg = build_config_from_kwargs(
                Some("db2://alice:s3cr3t_pw@db2.local:50000/SAMPLE"),
                None,
            )
            .expect("pwd cfg");
            let r1 = redacted_repr("SyncDB2Client", &pwd_cfg);
            assert!(r1.starts_with("SyncDB2Client("));
            assert!(!r1.contains("s3cr3t_pw"));
            assert!(r1.contains("db2.local"));
            assert!(r1.contains("SAMPLE"));

            let kwargs = PyDict::new(py);
            kwargs
                .set_item("krb_token", b"top_secret_krb_token".as_slice())
                .expect("tok");
            let tok_cfg =
                build_config_from_kwargs(Some("db2://db2.local:50000/SAMPLE"), Some(&kwargs))
                    .expect("tok cfg");
            let r2 = redacted_repr("SyncDB2Client", &tok_cfg);
            assert!(r2.starts_with("SyncDB2Client("));
            assert!(!r2.contains("top_secret_krb_token"));
            assert!(r2.contains("kerberos"));
        });
    }
}

#[cfg(test)]
mod wire_encode_tests {
    use super::*;
    use crate::codecs::{Db2ColumnMeta, Db2SqlType};
    use vertebra_db::wire_encode::WireOutputFormat;

    #[test]
    fn encodes_db2_rows_json_msgpack_and_dml() {
        let outcome = Db2StatementOutcome {
            columns: vec![
                Db2ColumnMeta {
                    name: "id".to_owned(),
                    sql_type: Db2SqlType::BigInt,
                    nullable: false,
                    display_size: None,
                    precision: None,
                    scale: None,
                },
                Db2ColumnMeta {
                    name: "amt".to_owned(),
                    sql_type: Db2SqlType::Decimal {
                        precision: 10,
                        scale: 2,
                    },
                    nullable: true,
                    display_size: None,
                    precision: Some(10),
                    scale: Some(2),
                },
            ],
            rows: vec![vec![
                Db2CellValue::Int64(9),
                Db2CellValue::Decimal("42.10".to_owned()),
            ]],
            rowcount: 1,
            lastrowid: None,
            has_result_set: true,
        };
        let json = encode_db2_wire(&outcome, WireQuery::Rows(WireOutputFormat::JsonBytes));
        assert_eq!(json.row_count, 1);
        assert_eq!(
            String::from_utf8(json.payload.unwrap().unwrap()).unwrap(),
            r#"[{"id":9,"amt":"42.10"}]"#
        );

        let dml = Db2StatementOutcome {
            columns: vec![],
            rows: vec![],
            rowcount: 5,
            lastrowid: None,
            has_result_set: false,
        };
        let dml_mp = encode_db2_wire(&dml, WireQuery::Rows(WireOutputFormat::MsgPackBytes));
        assert_eq!(dml_mp.row_count, 5);
        assert_eq!(dml_mp.payload.unwrap().unwrap(), vec![0x90]);
    }
}
