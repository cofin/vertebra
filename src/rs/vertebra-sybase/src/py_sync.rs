//! PyO3 synchronous Sybase client (`vertebra.db.adapters.sybase._native.SyncSybaseClient`) and shared config builder.

use std::sync::Arc;
use std::time::Duration;

use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyTuple};
use vertebra_core::tls::TlsProfile;
use vertebra_db::py_async::construct_py_arrow_cursor;
use vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer};

use crate::arrow_export::ShmArrowBatchPart;
use crate::client::SybaseClient;
use crate::codecs::SybaseQueryResult;
use crate::codecs::temporal::cell_to_py;
use crate::config::{
    SybaseClientConfig, SybaseIsolationLevel, SybasePasswordEncryption, SybaseTlsMode,
};
use crate::cursor_common::{display_column_name, materialize_rows, prepare_sql_and_params_cached};
use crate::cursor_sync::SyncSybaseCursor;
use crate::errors::{SybaseError, sybase_error_to_py};
use crate::py_params::prepare_many_sql_and_params;
use crate::runtime::{LeaseGuard, run_sync_with_completion_queue};

fn extract_optional_pem(
    field_name: &str,
    obj: Option<&Bound<'_, PyAny>>,
) -> Result<Option<Vec<u8>>, SybaseError> {
    let Some(val) = obj else {
        return Ok(None);
    };
    if val.is_none() {
        return Ok(None);
    }
    if let Some(bytes) = copy_bytes_like(val) {
        return Ok(Some(bytes));
    }
    match copy_contiguous_buffer(val) {
        Ok(Some(bytes)) => Ok(Some(bytes)),
        Ok(None) => Err(SybaseError::config(format!(
            "Sybase `{field_name}` must be bytes, bytearray, or contiguous memoryview"
        ))),
        Err(err) => Err(SybaseError::config(format!(
            "invalid Sybase `{field_name}` buffer: {err}"
        ))),
    }
}

/// Build and validate a [`SybaseClientConfig`] from Python constructor arguments.
#[allow(
    clippy::too_many_arguments,
    reason = "Matches the canonical PyO3 constructor keyword surface for SyncSybaseClient and AsyncSybaseClient"
)]
pub(crate) fn build_client_config(
    py: Python<'_>,
    dsn: &str,
    host: Option<String>,
    port: Option<i64>,
    database: Option<String>,
    user: Option<String>,
    password: Option<String>,
    application_name: Option<String>,
    charset: Option<String>,
    packet_size: Option<i64>,
    tls_mode: Option<&str>,
    tls_profile: Option<&str>,
    password_encryption: Option<&str>,
    ca_pem: Option<&Bound<'_, PyAny>>,
    client_cert_pem: Option<&Bound<'_, PyAny>>,
    client_key_pem: Option<&Bound<'_, PyAny>>,
    server_name: Option<String>,
    connect_timeout_ms: Option<i64>,
    query_timeout_ms: Option<i64>,
    statement_cache_capacity: usize,
    enable_lowercase_column_names: Option<bool>,
    allow_plaintext_login: Option<bool>,
) -> PyResult<SybaseClientConfig> {
    let outcome: Result<SybaseClientConfig, SybaseError> = (|| {
        let mut cfg = if dsn.trim().is_empty() {
            SybaseClientConfig::default()
        } else {
            SybaseClientConfig::from_dsn(dsn)?
        };

        if let Some(h) = host {
            cfg.host = h;
        }
        if let Some(p) = port {
            let parsed_port = u16::try_from(p).ok().filter(|v| *v >= 1).ok_or_else(|| {
                SybaseError::config(format!(
                    "Sybase TCP port `{p}` is out of bounds; expected 1..=65535"
                ))
            })?;
            cfg.port = parsed_port;
        }
        if let Some(db) = database {
            cfg.database = db;
        }
        if let Some(u) = user {
            cfg.user = u;
        }
        if let Some(pw) = password {
            cfg.password = pw;
        }
        if let Some(app) = application_name.filter(|s| !s.trim().is_empty()) {
            cfg.application_name = app;
        }
        if let Some(cs) = charset.filter(|s| !s.trim().is_empty()) {
            cfg.charset = cs;
        }
        if let Some(ps) = packet_size {
            let parsed_ps = u16::try_from(ps)
                .map_err(|_| SybaseError::config(format!("invalid Sybase packet_size `{ps}`")))?;
            cfg.packet_size = parsed_ps;
        }
        if let Some(mode) = tls_mode.filter(|s| !s.trim().is_empty()) {
            cfg.tls_mode = SybaseTlsMode::parse(mode)?;
        }
        if let Some(profile) = tls_profile.filter(|s| !s.trim().is_empty()) {
            cfg.tls_profile =
                TlsProfile::parse(profile).map_err(|e| SybaseError::config(e.to_string()))?;
        }
        if let Some(enc) = password_encryption.filter(|s| !s.trim().is_empty()) {
            cfg.password_encryption = SybasePasswordEncryption::parse(enc)?;
        }
        if let Some(pem) = extract_optional_pem("ca_pem", ca_pem)? {
            cfg.ca_pem = Some(pem);
        }
        if let Some(pem) = extract_optional_pem("client_cert_pem", client_cert_pem)? {
            cfg.client_cert_pem = Some(pem);
        }
        if let Some(pem) = extract_optional_pem("client_key_pem", client_key_pem)? {
            cfg.client_key_pem = Some(pem);
        }
        if let Some(sni) = server_name.filter(|s| !s.trim().is_empty()) {
            cfg.server_name = Some(sni);
        }
        if let Some(ms) = connect_timeout_ms {
            if ms < 1 {
                return Err(SybaseError::config(
                    "Sybase connect_timeout_ms must be >= 1",
                ));
            }
            cfg.connect_timeout = Duration::from_millis(ms as u64);
        }
        if let Some(ms) = query_timeout_ms {
            if ms < 1 {
                return Err(SybaseError::config("Sybase query_timeout_ms must be >= 1"));
            }
            cfg.query_timeout = Duration::from_millis(ms as u64);
        }
        cfg.statement_cache_capacity = statement_cache_capacity;
        if let Some(enabled) = enable_lowercase_column_names {
            cfg.enable_lowercase_column_names = enabled;
        }
        if let Some(allow_plaintext) = allow_plaintext_login {
            cfg.allow_plaintext_login = allow_plaintext;
        }

        cfg.validate()?;
        Ok(cfg)
    })();

    outcome.map_err(|err| sybase_error_to_py(py, err))
}

pub(crate) const fn tls_profile_as_str(profile: TlsProfile) -> &'static str {
    match profile {
        TlsProfile::Compatible => "compatible",
        TlsProfile::Strict => "strict",
    }
}

pub(crate) fn format_client_repr(class_name: &str, cfg: &SybaseClientConfig) -> String {
    format!(
        "{class_name}(host={:?}, port={}, database={:?}, user={:?}, tls_mode={:?})",
        cfg.host,
        cfg.port,
        cfg.database,
        cfg.user,
        cfg.tls_mode.as_str()
    )
}

pub(crate) fn result_to_py_rows_and_cols(
    py: Python<'_>,
    result: &SybaseQueryResult,
) -> PyResult<(Py<PyList>, Py<PyTuple>)> {
    let rows = materialize_rows(py, result)?;
    let py_rows = PyList::new(py, rows)?.unbind();
    let col_names: Vec<String> = result
        .columns
        .iter()
        .enumerate()
        .map(|(idx, c)| display_column_name(c, idx))
        .collect();
    let py_cols = PyTuple::new(py, col_names)?.unbind();
    Ok((py_rows, py_cols))
}

pub(crate) fn result_to_py_dicts(
    py: Python<'_>,
    result: &SybaseQueryResult,
) -> PyResult<Py<PyList>> {
    let col_names: Vec<String> = result
        .columns
        .iter()
        .enumerate()
        .map(|(idx, c)| display_column_name(c, idx))
        .collect();
    let mut dicts: Vec<Py<PyDict>> = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        let dict = PyDict::new(py);
        for (idx, cell) in row.iter().enumerate() {
            let key = col_names.get(idx).map(String::as_str).unwrap_or("col");
            let val = cell_to_py(py, cell)?;
            dict.set_item(key, val)?;
        }
        dicts.push(dict.unbind());
    }
    Ok(PyList::new(py, dicts)?.unbind())
}

pub(crate) fn result_to_py_value(
    py: Python<'_>,
    result: &SybaseQueryResult,
) -> PyResult<Py<PyAny>> {
    let Some(first_row) = result.rows.first() else {
        return Err(sybase_error_to_py(
            py,
            SybaseError::not_found("Sybase query returned no rows"),
        ));
    };
    let Some(first_cell) = first_row.first() else {
        return Err(sybase_error_to_py(
            py,
            SybaseError::not_found("Sybase query returned a row with zero columns"),
        ));
    };
    cell_to_py(py, first_cell)
}

pub(crate) fn shm_part_to_py_arrow_cursor(
    py: Python<'_>,
    part: ShmArrowBatchPart,
) -> PyResult<Py<PyAny>> {
    let (shm_name, byte_len, row_count, region) = part;
    construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region)
}

pub(crate) fn shm_parts_to_py_arrow_list(
    py: Python<'_>,
    parts: Vec<ShmArrowBatchPart>,
) -> PyResult<Py<PyList>> {
    let mut cursors = Vec::with_capacity(parts.len());
    for part in parts {
        cursors.push(shm_part_to_py_arrow_cursor(py, part)?);
    }
    Ok(PyList::new(py, cursors)?.unbind())
}

pub(crate) fn lease_stats_to_py(py: Python<'_>, client: &SybaseClient) -> PyResult<Py<PyDict>> {
    let attached = usize::from(client.is_lease_held());
    let dict = PyDict::new(py);
    dict.set_item("attached", attached)?;
    dict.set_item("active_leases", attached)?;
    Ok(dict.unbind())
}

pub(crate) fn stmt_cache_stats_to_py(
    py: Python<'_>,
    client: &SybaseClient,
) -> PyResult<Option<Py<PyDict>>> {
    let Some(st) = client.statement_cache_stats() else {
        return Ok(None);
    };
    let dict = PyDict::new(py);
    dict.set_item("capacity", st.capacity)?;
    dict.set_item("size", st.size)?;
    dict.set_item("hits", st.hits)?;
    dict.set_item("misses", st.misses)?;
    dict.set_item("inserts", st.inserts)?;
    dict.set_item("evictions", st.evictions)?;
    Ok(Some(dict.unbind()))
}

/// Synchronous pure-Rust SAP ASE / Sybase (TDS 5.0) client (`vertebra.db.adapters.sybase._native.SyncSybaseClient`).
#[pyclass(
    name = "SyncSybaseClient",
    module = "vertebra.db.adapters.sybase._native",
    frozen,
    immutable_type
)]
pub struct SyncSybaseClient {
    inner: Arc<SybaseClient>,
}

#[pymethods]
impl SyncSybaseClient {
    #[new]
    #[pyo3(signature = (
        dsn = "sybase://127.0.0.1:5000/master",
        *,
        host = None,
        port = None,
        database = None,
        user = None,
        password = None,
        application_name = None,
        charset = None,
        packet_size = None,
        tls_mode = None,
        tls_profile = None,
        password_encryption = None,
        ca_pem = None,
        client_cert_pem = None,
        client_key_pem = None,
        server_name = None,
        connect_timeout_ms = None,
        query_timeout_ms = None,
        statement_cache_capacity = 128,
        enable_lowercase_column_names = None,
        allow_plaintext_login = None
    ))]
    #[allow(
        clippy::too_many_arguments,
        reason = "Matches the canonical PyO3 constructor keyword surface for SyncSybaseClient"
    )]
    fn new(
        py: Python<'_>,
        dsn: &str,
        host: Option<String>,
        port: Option<i64>,
        database: Option<String>,
        user: Option<String>,
        password: Option<String>,
        application_name: Option<String>,
        charset: Option<String>,
        packet_size: Option<i64>,
        tls_mode: Option<&str>,
        tls_profile: Option<&str>,
        password_encryption: Option<&str>,
        ca_pem: Option<&Bound<'_, PyAny>>,
        client_cert_pem: Option<&Bound<'_, PyAny>>,
        client_key_pem: Option<&Bound<'_, PyAny>>,
        server_name: Option<String>,
        connect_timeout_ms: Option<i64>,
        query_timeout_ms: Option<i64>,
        statement_cache_capacity: usize,
        enable_lowercase_column_names: Option<bool>,
        allow_plaintext_login: Option<bool>,
    ) -> PyResult<Self> {
        let cfg = build_client_config(
            py,
            dsn,
            host,
            port,
            database,
            user,
            password,
            application_name,
            charset,
            packet_size,
            tls_mode,
            tls_profile,
            password_encryption,
            ca_pem,
            client_cert_pem,
            client_key_pem,
            server_name,
            connect_timeout_ms,
            query_timeout_ms,
            statement_cache_capacity,
            enable_lowercase_column_names,
            allow_plaintext_login,
        )?;
        let inner = SybaseClient::new(cfg).map_err(|e| sybase_error_to_py(py, e))?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    #[getter]
    fn dsn(&self) -> String {
        self.inner.config().dsn.clone()
    }

    #[getter]
    fn host(&self) -> String {
        self.inner.config().host.clone()
    }

    #[getter]
    fn port(&self) -> u16 {
        self.inner.config().port
    }

    #[getter]
    fn database(&self) -> String {
        self.inner.config().database.clone()
    }

    #[getter]
    fn user(&self) -> String {
        self.inner.config().user.clone()
    }

    #[getter]
    fn application_name(&self) -> String {
        self.inner.config().application_name.clone()
    }

    #[getter]
    fn charset(&self) -> String {
        self.inner.config().charset.clone()
    }

    #[getter]
    fn packet_size(&self) -> u16 {
        self.inner.config().packet_size
    }

    #[getter]
    fn tls_mode(&self) -> &'static str {
        self.inner.config().tls_mode.as_str()
    }

    #[getter]
    fn tls_profile(&self) -> &'static str {
        tls_profile_as_str(self.inner.config().tls_profile)
    }

    #[getter]
    fn password_encryption(&self) -> &'static str {
        self.inner.config().password_encryption.as_str()
    }

    #[getter]
    fn server_name(&self) -> Option<String> {
        self.inner.config().server_name.clone()
    }

    #[getter]
    fn connect_timeout_ms(&self) -> u64 {
        self.inner.config().connect_timeout.as_millis() as u64
    }

    #[getter]
    fn query_timeout_ms(&self) -> u64 {
        self.inner.config().query_timeout.as_millis() as u64
    }

    #[getter]
    fn statement_cache_capacity(&self) -> usize {
        self.inner.config().statement_cache_capacity
    }

    #[getter]
    fn enable_lowercase_column_names(&self) -> bool {
        self.inner.config().enable_lowercase_column_names
    }

    #[getter]
    fn allow_plaintext_login(&self) -> bool {
        self.inner.config().allow_plaintext_login
    }

    #[getter]
    fn in_transaction(&self) -> bool {
        self.inner.in_transaction()
    }

    #[getter]
    fn closed(&self) -> bool {
        self.inner.is_closed()
    }

    fn __repr__(&self) -> String {
        format_client_repr("SyncSybaseClient", self.inner.config())
    }

    fn connect(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.connect().await })
            .map_err(|e| sybase_error_to_py(py, e))
    }

    fn ping(&self, py: Python<'_>) -> PyResult<bool> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.ping().await })
            .map_err(|e| sybase_error_to_py(py, e))
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        let res = run_sync_with_completion_queue(py, async move { client.close().await });
        self.inner.release_lease(py);
        res.map_err(|e| sybase_error_to_py(py, e))
    }

    fn use_database(&self, py: Python<'_>, database: &str) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        let db = database.to_string();
        run_sync_with_completion_queue(py, async move { client.use_database(&db).await })
            .map_err(|e| sybase_error_to_py(py, e))
    }

    fn attach_lease(&self, py: Python<'_>, release: Py<PyAny>) {
        self.inner.attach_lease(py, LeaseGuard::new(release));
    }

    fn release_lease(&self, py: Python<'_>) {
        self.inner.release_lease(py);
    }

    #[pyo3(signature = (*, lazy_begin = false))]
    fn cursor(&self, lazy_begin: bool) -> SyncSybaseCursor {
        SyncSybaseCursor::new(Arc::clone(&self.inner), lazy_begin)
    }

    fn cancel(&self) {
        self.inner.cancel();
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn fetch_rows(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<(Py<PyList>, Py<PyTuple>)> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        let res = run_sync_with_completion_queue(py, async move {
            client.execute_statement(&rewritten, &bound).await
        })
        .map_err(|e| sybase_error_to_py(py, e))?;
        result_to_py_rows_and_cols(py, &res)
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn fetch_dicts(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyList>> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        let res = run_sync_with_completion_queue(py, async move {
            client.execute_statement(&rewritten, &bound).await
        })
        .map_err(|e| sybase_error_to_py(py, e))?;
        result_to_py_dicts(py, &res)
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        let res = run_sync_with_completion_queue(py, async move {
            client.execute_statement(&rewritten, &bound).await
        })
        .map_err(|e| sybase_error_to_py(py, e))?;
        result_to_py_value(py, &res)
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn execute_dml(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<(i64, Option<i64>)> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        let res = run_sync_with_completion_queue(py, async move {
            client.execute_statement(&rewritten, &bound).await
        })
        .map_err(|e| sybase_error_to_py(py, e))?;
        Ok((res.rows_affected, None))
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn execute(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<i64> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        let res = run_sync_with_completion_queue(py, async move {
            client.execute_statement(&rewritten, &bound).await
        })
        .map_err(|e| sybase_error_to_py(py, e))?;
        Ok(res.rows_affected.max(0))
    }

    fn execute_many(
        &self,
        py: Python<'_>,
        sql: &str,
        parameter_sets: &Bound<'_, PyAny>,
    ) -> PyResult<i64> {
        let (rewritten, sets) = prepare_many_sql_and_params(sql, parameter_sets)
            .map_err(|e| sybase_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(
            py,
            async move { client.execute_many(&rewritten, &sets).await },
        )
        .map_err(|e| sybase_error_to_py(py, e))
    }

    #[pyo3(signature = (isolation_level = None))]
    fn begin(&self, py: Python<'_>, isolation_level: Option<&str>) -> PyResult<()> {
        let parsed = match isolation_level {
            Some(raw) => {
                Some(SybaseIsolationLevel::parse(raw).map_err(|e| sybase_error_to_py(py, e))?)
            }
            None => None,
        };
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.begin(parsed).await })
            .map_err(|e| sybase_error_to_py(py, e))
    }

    fn commit(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.commit().await })
            .map_err(|e| sybase_error_to_py(py, e))
    }

    fn rollback(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.rollback().await })
            .map_err(|e| sybase_error_to_py(py, e))
    }

    fn savepoint(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        let sp = name.to_string();
        run_sync_with_completion_queue(py, async move { client.savepoint(&sp).await })
            .map_err(|e| sybase_error_to_py(py, e))
    }

    fn rollback_to_savepoint(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        let sp = name.to_string();
        run_sync_with_completion_queue(py, async move { client.rollback_to_savepoint(&sp).await })
            .map_err(|e| sybase_error_to_py(py, e))
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        let part = run_sync_with_completion_queue(py, async move {
            client.select_to_arrow(&rewritten, &bound).await
        })
        .map_err(|e| sybase_error_to_py(py, e))?;
        shm_part_to_py_arrow_cursor(py, part)
    }

    #[pyo3(signature = (sql, parameters = None, batch_size = 1024))]
    fn stream_arrow_batches(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<Py<PyList>> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        let parts = run_sync_with_completion_queue(py, async move {
            client
                .stream_arrow_batch_parts(&rewritten, &bound, batch_size)
                .await
        })
        .map_err(|e| sybase_error_to_py(py, e))?;
        shm_parts_to_py_arrow_list(py, parts)
    }

    fn lease_stats(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        lease_stats_to_py(py, &self.inner)
    }

    fn statement_cache_stats(&self, py: Python<'_>) -> PyResult<Option<Py<PyDict>>> {
        stmt_cache_stats_to_py(py, &self.inner)
    }
}

#[cfg(test)]
mod tests {
    use vertebra_db::py_errors::resolve_db_exceptions;

    use super::*;

    #[test]
    fn repr_redacts_password() {
        Python::initialize();
        Python::attach(|py| {
            let client = SyncSybaseClient::new(
                py,
                "sybase://sa:s3cr3t@db.local:5000/master",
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
                None,
                None,
                None,
                None,
                128,
                None,
                None,
            )
            .expect("client");
            let repr = client.__repr__();
            assert!(!repr.contains("s3cr3t"));
            assert!(repr.contains("SyncSybaseClient"));
        });
    }

    #[test]
    fn keyword_arguments_override_dsn_values() {
        Python::initialize();
        Python::attach(|py| {
            let client = SyncSybaseClient::new(
                py,
                "sybase://sa:pw@db.local:5000/master",
                None,
                Some(5002),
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
                None,
                None,
                128,
                None,
                None,
            )
            .expect("client");
            assert_eq!(client.port(), 5002);
        });
    }

    #[test]
    fn invalid_packet_size_raises_interface_error_at_construction() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).unwrap();
            let err = SyncSybaseClient::new(
                py,
                "sybase://127.0.0.1:5000/master",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                Some(1000),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                128,
                None,
                None,
            )
            .err()
            .expect("invalid packet_size");
            assert!(err.is_instance(py, types.interface.bind(py)));
        });
    }

    #[test]
    fn empty_fetch_value_raises_not_found_error() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).unwrap();
            let empty = SybaseQueryResult::default();
            let err = result_to_py_value(py, &empty).unwrap_err();
            assert!(err.is_instance(py, types.not_found.bind(py)));
        });
    }
}
