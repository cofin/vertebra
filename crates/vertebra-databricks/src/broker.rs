//! Shared-memory broker backend and `PyCapsule` entrypoint for Databricks SQL
//! (`DIALECT_TAG_DATABRICKS = 13`).

use std::collections::BTreeMap;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyCapsule;
use url::Url;
use vertebra_core::broker::DIALECT_TAG_DATABRICKS;
use vertebra_db::arrow_shm::{ShmArrowFrameHeader, release_owned_shm_arrow_region};
use vertebra_db::broker_state::{
    BrokerArrowResult, BrokerDialect, BrokerExecOutcome, BrokerPinnedOp, BrokerRequestContext,
    BrokerUnpinnedOp, GenericBrokerEngine, split_ipc_into_pages,
};
#[cfg(feature = "pyo3")]
use vertebra_db::new_broker_engine_pycapsule;
use vertebra_db::runtime::block_on_runtime;
use vertebra_db::sql_text::strip_leading_sql_comments;
use vertebra_db::{
    BrokerEngineBackend, BrokerPoolBackend, DbRpcDecodedRequest, DbRpcScalar, PlaceholderStyle,
    is_valid_sqlstate, normalize_placeholders,
};

use crate::client::{DatabricksClient, DatabricksClientConfig};
use crate::codec::{
    DatabricksCellValue, DatabricksParameter, DatabricksQueryOptions, DatabricksQueryResult,
    ProtocolMode, ResultDisposition, parse_http_path,
};
use crate::errors::{DatabricksError, sanitize_secret_text};
use crate::rest_models::format_wait_timeout;
use crate::token::TokenSource;

const DATABRICKS_MAX_ACTIVE_SHM: usize = 64;

#[derive(Debug, thiserror::Error)]
pub(crate) enum DatabricksBrokerError {
    #[error("{}", sanitize_secret_text(&.0.to_string()))]
    Client(#[from] DatabricksError),
    #[error("{0}")]
    NotSupported(String),
}

struct DatabricksBrokerPool {
    client: Arc<DatabricksClient>,
}

struct DatabricksPinnedConn;

fn percent_decode_str(input: &str) -> Result<String, String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("malformed percent-encoding in Databricks DSN".to_string());
            }
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            match (hi, lo) {
                (Some(h), Some(l)) => {
                    out.push(((h << 4) | l) as u8);
                    i += 3;
                }
                _ => return Err("malformed percent-encoding in Databricks DSN".to_string()),
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "invalid UTF-8 in Databricks DSN credentials".to_string())
}

fn parse_databricks_broker_dsn(
    dsn: &str,
    max_size: u32,
) -> Result<(DatabricksClientConfig, TokenSource), String> {
    if max_size == 0 {
        return Err("Databricks pool max_size must be >= 1".to_string());
    }
    let trimmed = dsn.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return Err("Databricks DSN must not be empty or contain NUL bytes".to_string());
    }
    let Some((scheme, _)) = trimmed.split_once("://") else {
        return Err("Databricks DSN must use the `databricks://` scheme".to_string());
    };
    if !scheme.eq_ignore_ascii_case("databricks") {
        return Err(format!(
            "invalid Databricks DSN scheme `{scheme}://` (expected `databricks://`)"
        ));
    }

    let parsed = Url::parse(trimmed).map_err(|e| {
        format!(
            "invalid Databricks DSN URL: {}",
            sanitize_secret_text(&e.to_string())
        )
    })?;
    let host = parsed
        .host_str()
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .ok_or_else(|| "Databricks DSN must specify a non-empty host".to_string())?;

    let mut token = match parsed.password() {
        Some(pw) if !pw.is_empty() => Some(percent_decode_str(pw)?),
        _ if !parsed.username().is_empty() => Some(percent_decode_str(parsed.username())?),
        _ => None,
    };

    let url_path = parsed.path().trim();
    let mut http_path = if url_path.is_empty() || url_path == "/" {
        String::new()
    } else {
        url_path.to_string()
    };
    let mut warehouse_id: Option<String> = None;
    let mut catalog: Option<String> = None;
    let mut schema: Option<String> = None;
    let mut protocol = ProtocolMode::Auto;
    let mut disposition = ResultDisposition::ExternalLinks;
    let mut wait_timeout_secs = DatabricksClientConfig::default().wait_timeout_secs;
    let mut query_timeout_ms: Option<u64> = None;
    let mut transport_scheme = "https".to_string();

    for (raw_key, raw_val) in parsed.query_pairs() {
        let key = raw_key.trim().to_ascii_lowercase();
        let val = raw_val.trim();
        if val.is_empty() {
            continue;
        }
        match key.as_str() {
            "http_path" => {
                http_path = val.to_string();
            }
            "warehouse_id" => {
                warehouse_id = Some(val.to_string());
            }
            "catalog" => {
                catalog = Some(val.to_string());
            }
            "schema" => {
                schema = Some(val.to_string());
            }
            "token" | "access_token" => {
                token = Some(val.to_string());
            }
            "protocol" => {
                protocol =
                    ProtocolMode::parse(val).map_err(|e| sanitize_secret_text(&e.to_string()))?;
            }
            "disposition" => {
                disposition = ResultDisposition::parse(val)
                    .map_err(|e| sanitize_secret_text(&e.to_string()))?;
            }
            "scheme" => {
                if val.eq_ignore_ascii_case("http") {
                    transport_scheme = "http".to_string();
                } else if val.eq_ignore_ascii_case("https") {
                    transport_scheme = "https".to_string();
                } else {
                    return Err(format!(
                        "invalid Databricks DSN `scheme` `{val}` (expected http or https)"
                    ));
                }
            }
            "wait_timeout_secs" => {
                let secs = val.parse::<u64>().map_err(|_| {
                    "invalid Databricks DSN `wait_timeout_secs` integer".to_string()
                })?;
                let _ = format_wait_timeout(secs).map_err(|e| e.to_string())?;
                wait_timeout_secs = secs;
            }
            "query_timeout_ms" => {
                let ms = val
                    .parse::<u64>()
                    .map_err(|_| "invalid Databricks DSN `query_timeout_ms` integer".to_string())?;
                query_timeout_ms = Some(ms);
            }
            _ => {}
        }
    }

    let raw_token = token.ok_or_else(|| {
        "Databricks DSN requires a bearer token (userinfo or `?token=...`)".to_string()
    })?;
    let token_source =
        TokenSource::from_static(raw_token).map_err(|e| sanitize_secret_text(&e.to_string()))?;

    let _ = parse_http_path(&http_path, warehouse_id.as_deref(), protocol)
        .map_err(|e| sanitize_secret_text(&e.to_string()))?;

    let host_url = match parsed.port() {
        Some(port) => format!("{transport_scheme}://{host}:{port}"),
        None => format!("{transport_scheme}://{host}"),
    };

    let cfg = DatabricksClientConfig {
        host: host_url,
        http_path,
        warehouse_id,
        catalog,
        schema,
        protocol,
        wait_timeout_secs,
        query_timeout_ms,
        disposition,
        ..Default::default()
    };

    Ok((cfg, token_source))
}

fn sql_returns_rows(sql: &str) -> bool {
    let trimmed = strip_leading_sql_comments(sql).trim_start();
    let unparen = trimmed.trim_start_matches('(').trim_start();
    let keyword: String = unparen
        .chars()
        .take_while(|c| c.is_ascii_alphabetic() || *c == '_')
        .collect();
    matches!(
        keyword.to_ascii_uppercase().as_str(),
        "SELECT" | "WITH" | "TABLE" | "VALUES" | "SHOW" | "DESCRIBE" | "DESC" | "EXPLAIN" | "FROM"
    )
}

fn scalar_to_databricks_param(name: Option<String>, scalar: &DbRpcScalar) -> DatabricksParameter {
    let (value, param_type) = match scalar {
        DbRpcScalar::Null => (None, Some("STRING".to_string())),
        DbRpcScalar::Bool(b) => (
            Some(if *b { "true" } else { "false" }.to_string()),
            Some("BOOLEAN".to_string()),
        ),
        DbRpcScalar::Int(v) => (Some(v.to_string()), Some("BIGINT".to_string())),
        DbRpcScalar::UInt(v) => (Some(v.to_string()), Some("BIGINT".to_string())),
        DbRpcScalar::Float(f) => (Some(f.to_string()), Some("DOUBLE".to_string())),
        DbRpcScalar::Str(s) => (Some(s.clone()), Some("STRING".to_string())),
        DbRpcScalar::Bytes(b) => (Some(BASE64_STD.encode(b)), Some("BINARY".to_string())),
    };
    DatabricksParameter {
        name,
        value,
        param_type,
    }
}

fn prepare_databricks_sql_and_opts(
    sql: &str,
    params: &[DbRpcScalar],
    named_params: Option<&BTreeMap<String, DbRpcScalar>>,
) -> (String, DatabricksQueryOptions) {
    let (exec_sql, parameters) = if let Some(named_map) = named_params {
        let encoded = named_map
            .iter()
            .map(|(k, v)| {
                let cleaned = k.strip_prefix(':').unwrap_or(k).to_string();
                scalar_to_databricks_param(Some(cleaned), v)
            })
            .collect();
        (sql.to_owned(), encoded)
    } else if !params.is_empty() {
        let (norm_sql, _) = normalize_placeholders(sql, PlaceholderStyle::QuestionMark);
        let encoded = params
            .iter()
            .map(|v| scalar_to_databricks_param(None, v))
            .collect();
        (norm_sql, encoded)
    } else {
        (sql.to_owned(), Vec::new())
    };
    let opts = DatabricksQueryOptions {
        parameters,
        ..Default::default()
    };
    (exec_sql, opts)
}

fn databricks_cell_to_scalar(cell: &DatabricksCellValue) -> DbRpcScalar {
    match cell {
        DatabricksCellValue::Null => DbRpcScalar::Null,
        DatabricksCellValue::Bool(b) => DbRpcScalar::Bool(*b),
        DatabricksCellValue::Int64(v) => DbRpcScalar::Int(*v),
        DatabricksCellValue::Float64(f) => DbRpcScalar::Float(*f),
        DatabricksCellValue::String(s) | DatabricksCellValue::Json(s) => {
            DbRpcScalar::Str(s.clone())
        }
        DatabricksCellValue::Bytes(b) => DbRpcScalar::Bytes(b.clone()),
    }
}

fn classify_sqlstate_class(sqlstate: Option<&str>) -> Option<&'static str> {
    let code = sqlstate?.trim();
    if code.starts_with("08") {
        Some("ConnectionFailure")
    } else if code == "57014"
        || code.eq_ignore_ascii_case("HYT00")
        || code.eq_ignore_ascii_case("HYT01")
    {
        Some("OperationalError")
    } else if code.starts_with("42") {
        Some("ProgrammingError")
    } else if code.starts_with("22") {
        Some("DataError")
    } else if code.starts_with("23") {
        Some("IntegrityError")
    } else {
        None
    }
}

fn normalize_valid_sqlstate(sqlstate: Option<&str>) -> Option<String> {
    let code = sqlstate?.trim().to_ascii_uppercase();
    is_valid_sqlstate(&code).then_some(code)
}

fn classify_databricks_error(err: &DatabricksBrokerError) -> (&'static str, Option<String>) {
    match err {
        DatabricksBrokerError::NotSupported(_) => ("NotSupportedError", None),
        DatabricksBrokerError::Client(inner) => match inner {
            DatabricksError::Auth(_) => ("OperationalError", None),
            DatabricksError::Api {
                status, sqlstate, ..
            } => {
                let class = classify_sqlstate_class(sqlstate.as_deref()).unwrap_or(match status {
                    401 | 403 | 408 | 429 | 500 | 502 | 503 | 504 => "OperationalError",
                    400 | 404 => "ProgrammingError",
                    _ => "DatabaseError",
                });
                (class, normalize_valid_sqlstate(sqlstate.as_deref()))
            }
            DatabricksError::Http(_) => ("ConnectionFailure", None),
            DatabricksError::Thrift {
                message, sqlstate, ..
            } => {
                let has_sqlstate = sqlstate.as_deref().is_some_and(|s| !s.trim().is_empty());
                let class = classify_sqlstate_class(sqlstate.as_deref()).unwrap_or_else(|| {
                    if has_sqlstate {
                        "DatabaseError"
                    } else {
                        let lower = message.to_ascii_lowercase();
                        if lower.contains("connection reset")
                            || lower.contains("broken pipe")
                            || lower.contains("unexpected eof")
                        {
                            "ConnectionFailure"
                        } else if lower.contains("timeout") || lower.contains("timed out") {
                            "OperationalError"
                        } else {
                            "DatabaseError"
                        }
                    }
                });
                (class, normalize_valid_sqlstate(sqlstate.as_deref()))
            }
            DatabricksError::Cancelled(_) => ("QueryCancelledError", Some("57014".to_string())),
            DatabricksError::Timeout(_) => ("OperationalError", Some("57014".to_string())),
            DatabricksError::InvalidArgument(_) | DatabricksError::Closed => {
                ("InterfaceError", None)
            }
            DatabricksError::Codec(_) => ("DataError", None),
            DatabricksError::Shm(_) => ("DatabaseError", None),
        },
    }
}

fn query_result_to_outcome(sql: &str, result: DatabricksQueryResult) -> BrokerExecOutcome {
    if !sql_returns_rows(sql)
        && let Some(affected) = result.num_dml_affected_rows
    {
        return BrokerExecOutcome::Count {
            rowcount: affected,
            lastrowid: None,
        };
    }
    if result.columns.is_empty() && result.schema.is_empty() {
        return BrokerExecOutcome::Count {
            rowcount: result.num_dml_affected_rows.unwrap_or(0),
            lastrowid: None,
        };
    }
    let columns = if !result.columns.is_empty() {
        result.columns
    } else {
        result.schema.into_iter().map(|c| c.name).collect()
    };
    let rows: Vec<Vec<DbRpcScalar>> = result
        .rows
        .iter()
        .map(|row| row.iter().map(databricks_cell_to_scalar).collect())
        .collect();
    let rowcount = i64::try_from(rows.len()).unwrap_or(i64::MAX);
    BrokerExecOutcome::Rows {
        rowcount,
        columns,
        rows,
    }
}

fn execute_databricks_statement(
    pool: &Arc<DatabricksBrokerPool>,
    sql: &str,
    params: &[DbRpcScalar],
    named_params: Option<&BTreeMap<String, DbRpcScalar>>,
) -> Result<BrokerExecOutcome, DatabricksBrokerError> {
    let (exec_sql, opts) = prepare_databricks_sql_and_opts(sql, params, named_params);
    let client = Arc::clone(&pool.client);
    let run_sql = exec_sql.clone();
    let result = block_on_runtime(async move { client.execute_statement(&run_sql, &opts).await })?;
    Ok(query_result_to_outcome(&exec_sql, result))
}

struct DatabricksBrokerDialect;

impl BrokerDialect for DatabricksBrokerDialect {
    type Pool = DatabricksBrokerPool;
    type Conn = DatabricksPinnedConn;
    type CancelToken = ();
    type Error = DatabricksBrokerError;

    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_DATABRICKS
    }

    fn dialect_name(&self) -> &'static str {
        "databricks"
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::QuestionMark
    }

    fn supports_named_params(&self) -> bool {
        true
    }

    fn max_active_shm_per_pool(&self) -> Option<usize> {
        Some(DATABRICKS_MAX_ACTIVE_SHM)
    }

    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<Arc<Self::Pool>, String> {
        let (cfg, token_source) = parse_databricks_broker_dsn(dsn, max_size)?;
        let client = DatabricksClient::new(cfg, token_source)
            .map_err(|e| sanitize_secret_text(&e.to_string()))?;
        Ok(Arc::new(DatabricksBrokerPool {
            client: Arc::new(client),
        }))
    }

    fn begin_close_pool(&self, pool: &Arc<Self::Pool>) {
        let client = Arc::clone(&pool.client);
        let _ = block_on_runtime(async move { client.cancel_active(None).await });
    }

    fn close_pool(&self, pool: Arc<Self::Pool>) {
        let client = Arc::clone(&pool.client);
        let _ = block_on_runtime(async move { client.close_async().await });
    }

    fn acquire_native(
        &self,
        pool: &Arc<Self::Pool>,
        _ctx: BrokerRequestContext,
    ) -> Result<Self::Conn, Self::Error> {
        pool.client.ensure_open()?;
        Ok(DatabricksPinnedConn)
    }

    fn execute_pinned(
        &self,
        pool: &Arc<Self::Pool>,
        _conn: &mut Self::Conn,
        op: BrokerPinnedOp<'_>,
        _ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        match op {
            BrokerPinnedOp::Execute {
                sql,
                params,
                named_params,
            } => execute_databricks_statement(pool, sql, params, named_params),
            BrokerPinnedOp::Begin(_) => Err(DatabricksBrokerError::NotSupported(
                "explicit multi-statement transactions (BEGIN) are not supported by the Databricks broker pool"
                    .to_string(),
            )),
            BrokerPinnedOp::Commit => Err(DatabricksBrokerError::NotSupported(
                "explicit transactions (COMMIT) are not supported by the Databricks broker pool"
                    .to_string(),
            )),
            BrokerPinnedOp::Rollback => Err(DatabricksBrokerError::NotSupported(
                "explicit transactions (ROLLBACK) are not supported by the Databricks broker pool"
                    .to_string(),
            )),
            BrokerPinnedOp::Savepoint(_)
            | BrokerPinnedOp::ReleaseSavepoint(_)
            | BrokerPinnedOp::RollbackToSavepoint(_) => Err(DatabricksBrokerError::NotSupported(
                "savepoints are not supported by the Databricks broker pool".to_string(),
            )),
            BrokerPinnedOp::ExecuteMany { .. } => Err(DatabricksBrokerError::NotSupported(
                "EXECUTE_MANY is not supported by the Databricks broker pool".to_string(),
            )),
        }
    }

    fn execute_unpinned(
        &self,
        pool: &Arc<Self::Pool>,
        op: BrokerUnpinnedOp<'_>,
        _ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        match op {
            BrokerUnpinnedOp::Execute {
                sql,
                params,
                named_params,
            } => execute_databricks_statement(pool, sql, params, named_params),
            BrokerUnpinnedOp::ExecuteMany { .. } => Err(DatabricksBrokerError::NotSupported(
                "EXECUTE_MANY is not supported by the Databricks broker pool".to_string(),
            )),
        }
    }

    fn reset_connection(&self, _pool: &Arc<Self::Pool>, _conn: Self::Conn) {}

    fn cancel_request(
        &self,
        pool: &Arc<Self::Pool>,
        _ctx: BrokerRequestContext,
    ) -> Result<(), Self::Error> {
        let client = Arc::clone(&pool.client);
        block_on_runtime(async move { client.cancel_active(None).await })?;
        Ok(())
    }

    fn classify_error(&self, err: &Self::Error) -> (&'static str, Option<String>) {
        classify_databricks_error(err)
    }

    fn select_arrow_ipc(
        &self,
        pool: &Arc<Self::Pool>,
        _conn: Option<&mut Self::Conn>,
        req: &DbRpcDecodedRequest,
    ) -> Result<Option<BrokerArrowResult>, Self::Error> {
        if req.chunk_rows == 0 {
            return Ok(None);
        }
        let Some(sql) = req.sql.as_deref() else {
            return Ok(None);
        };
        if !sql_returns_rows(sql) {
            return Ok(None);
        }
        let (exec_sql, opts) =
            prepare_databricks_sql_and_opts(sql, &req.params, req.named_params.as_ref());
        let client = Arc::clone(&pool.client);
        let outcome =
            block_on_runtime(async move { client.execute_arrow_shm(&exec_sql, &opts).await })?;

        let paged = {
            // SAFETY: `outcome.region` is exclusively owned by this `ArrowShmOutcome` after
            // `execute_arrow_shm` completed and remains mapped until `outcome` is released below.
            let slice = unsafe { outcome.region.as_slice() };
            let header = ShmArrowFrameHeader::from_slice(slice)
                .map_err(|e| DatabricksBrokerError::Client(DatabricksError::Shm(e)))?;
            let len = usize::try_from(header.byte_len).map_err(|_| {
                DatabricksBrokerError::Client(DatabricksError::Shm(
                    "corrupted ShmArrowFrameHeader byte_len overflows usize".to_string(),
                ))
            })?;
            let end = ShmArrowFrameHeader::SIZE
                .checked_add(len)
                .filter(|&total| total <= slice.len() && total <= isize::MAX as usize)
                .ok_or_else(|| {
                    DatabricksBrokerError::Client(DatabricksError::Shm(
                        "corrupted ShmArrowFrameHeader byte_len exceeds region size".to_string(),
                    ))
                })?;
            let chunk_size = usize::try_from(req.chunk_rows).unwrap_or(usize::MAX).max(1);
            split_ipc_into_pages(&slice[ShmArrowFrameHeader::SIZE..end], chunk_size)
                .map_err(|e| DatabricksBrokerError::Client(DatabricksError::Codec(e)))
        };
        let _ = release_owned_shm_arrow_region(&outcome.shm_name, &outcome.region);
        drop(outcome);

        let (columns, pages) = paged?;
        Ok(Some(BrokerArrowResult { columns, pages }))
    }
}

/// Shared-memory broker backend for Databricks SQL (`DIALECT_TAG_DATABRICKS = 13`).
pub struct DatabricksBrokerBackend {
    engine: GenericBrokerEngine<DatabricksBrokerDialect>,
}

impl Default for DatabricksBrokerBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl DatabricksBrokerBackend {
    /// Construct a new [`DatabricksBrokerBackend`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            engine: GenericBrokerEngine::new(DatabricksBrokerDialect),
        }
    }

    /// Release and unlink a retained `VTBARROW` shared-memory segment by name.
    pub fn release_shm(&self, shm_name: &str) -> bool {
        self.engine.release_shm(shm_name)
    }

    /// Return the number of retained `VTBARROW` SHM segments currently held open.
    #[must_use]
    pub fn active_shm_count(&self) -> usize {
        self.engine.active_shm_count()
    }

    /// Return the number of active paged cursors currently retained by the broker.
    #[must_use]
    pub fn active_cursor_count(&self) -> usize {
        self.engine.active_cursor_count()
    }

    /// Close all pools and release all retained shared-memory segments.
    pub fn close(&self) {
        self.engine.close();
    }
}

impl BrokerEngineBackend for DatabricksBrokerBackend {
    fn dialect_tag(&self) -> u16 {
        self.engine.dialect_tag()
    }

    fn dialect_name(&self) -> &'static str {
        self.engine.dialect_name()
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        self.engine.normalize_statement(sql)
    }
}

impl BrokerPoolBackend for DatabricksBrokerBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        self.engine.open_pool(dsn, max_size)
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        self.engine.execute(pool_id, frame)
    }

    fn close_pool(&self, pool_id: u64) {
        self.engine.close_pool(pool_id);
    }
}

/// Export the `vertebra.BrokerEngineCapsule` `PyCapsule` for Databricks (`DIALECT_TAG_DATABRICKS = 13`).
#[cfg(feature = "pyo3")]
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(DatabricksBrokerBackend::new()))
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::io::{Cursor, Write as _};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use arrow_array::{Array as _, Int64Array, RecordBatch, StringArray};
    use arrow_ipc::reader::StreamReader;
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use http::{Method, Request, Response, StatusCode};
    use http_body_util::{BodyExt as _, Full};
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use lz4_flex::frame::FrameEncoder;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;
    use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader, DbRpcOp};
    use vertebra_db::arrow_shm::read_shm_arrow_frame;
    use vertebra_db::wire_encode::{write_mp_str, write_mp_u64};
    use vertebra_db::{ForeignEngineCapsule, new_broker_engine_capsule};

    use super::*;

    fn encode_test_request(
        op: DbRpcOp,
        request_id: u64,
        lease_slot: u32,
        lease_generation: u64,
        sql: Option<&str>,
        savepoint: Option<&str>,
        chunk_rows: u64,
    ) -> Vec<u8> {
        let mut out = DbRpcHeader::new(op, request_id, lease_slot, lease_generation)
            .encode()
            .to_vec();
        out.push(0x9a);
        write_mp_u64(&mut out, u64::from(DBRPC_VERSION));
        write_mp_u64(&mut out, u64::from(op as u8));
        write_mp_u64(&mut out, request_id);
        write_mp_u64(&mut out, u64::from(lease_slot));
        write_mp_u64(&mut out, lease_generation);
        match sql {
            Some(s) => write_mp_str(&mut out, s),
            None => out.push(0xc0),
        }
        out.push(0xc0);
        match savepoint {
            Some(sp) => write_mp_str(&mut out, sp),
            None => out.push(0xc0),
        }
        write_mp_u64(&mut out, chunk_rows);
        out.push(0xc0);
        out
    }

    fn decode_mp_u64(src: &[u8], pos: &mut usize) -> u64 {
        let tag = src[*pos];
        *pos += 1;
        match tag {
            0x00..=0x7f => u64::from(tag),
            0xcc => {
                let v = src[*pos];
                *pos += 1;
                u64::from(v)
            }
            0xcd => {
                let v = u16::from_be_bytes([src[*pos], src[*pos + 1]]);
                *pos += 2;
                u64::from(v)
            }
            0xce => {
                let v =
                    u32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]]);
                *pos += 4;
                u64::from(v)
            }
            0xcf => {
                let v = u64::from_be_bytes(src[*pos..*pos + 8].try_into().unwrap());
                *pos += 8;
                v
            }
            other => panic!("unexpected u64 msgpack tag 0x{other:02x}"),
        }
    }

    fn decode_mp_i64(src: &[u8], pos: &mut usize) -> i64 {
        let tag = src[*pos];
        *pos += 1;
        match tag {
            0x00..=0x7f => i64::from(tag),
            0xe0..=0xff => i64::from(tag as i8),
            0xcc => {
                let v = src[*pos];
                *pos += 1;
                i64::from(v)
            }
            0xd0 => {
                let v = src[*pos] as i8;
                *pos += 1;
                i64::from(v)
            }
            0xd1 => {
                let v = i16::from_be_bytes([src[*pos], src[*pos + 1]]);
                *pos += 2;
                i64::from(v)
            }
            0xd2 => {
                let v =
                    i32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]]);
                *pos += 4;
                i64::from(v)
            }
            0xd3 => {
                let v = i64::from_be_bytes(src[*pos..*pos + 8].try_into().unwrap());
                *pos += 8;
                v
            }
            other => panic!("unexpected i64 msgpack tag 0x{other:02x}"),
        }
    }

    fn decode_mp_opt_str(src: &[u8], pos: &mut usize) -> Option<String> {
        let tag = src[*pos];
        *pos += 1;
        match tag {
            0xc0 => None,
            0xa0..=0xbf => {
                let len = usize::from(tag & 0x1f);
                let s = String::from_utf8(src[*pos..*pos + len].to_vec()).unwrap();
                *pos += len;
                Some(s)
            }
            0xd9 => {
                let len = usize::from(src[*pos]);
                *pos += 1;
                let s = String::from_utf8(src[*pos..*pos + len].to_vec()).unwrap();
                *pos += len;
                Some(s)
            }
            0xda => {
                let len = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
                *pos += 2;
                let s = String::from_utf8(src[*pos..*pos + len].to_vec()).unwrap();
                *pos += len;
                Some(s)
            }
            other => panic!("unexpected str msgpack tag 0x{other:02x}"),
        }
    }

    fn decode_mp_opt_str_vec(src: &[u8], pos: &mut usize) -> Option<Vec<String>> {
        let tag = src[*pos];
        *pos += 1;
        let len = match tag {
            0xc0 => return None,
            0x90..=0x9f => usize::from(tag & 0x0f),
            0xdc => {
                let n = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
                *pos += 2;
                n
            }
            other => panic!("unexpected array msgpack tag 0x{other:02x}"),
        };
        let mut out = Vec::with_capacity(len);
        for _ in 0..len {
            out.push(decode_mp_opt_str(src, pos).expect("column name string"));
        }
        Some(out)
    }

    fn skip_mp_val(src: &[u8], pos: &mut usize) {
        let tag = src[*pos];
        *pos += 1;
        match tag {
            0x00..=0x7f | 0xc0 | 0xc2 | 0xc3 | 0xe0..=0xff => {}
            0x80..=0x8f => {
                for _ in 0..(tag & 0x0f) {
                    skip_mp_val(src, pos);
                    skip_mp_val(src, pos);
                }
            }
            0x90..=0x9f => {
                for _ in 0..(tag & 0x0f) {
                    skip_mp_val(src, pos);
                }
            }
            0xa0..=0xbf => *pos += usize::from(tag & 0x1f),
            0xc4 => {
                let len = usize::from(src[*pos]);
                *pos += 1 + len;
            }
            0xc5 => {
                let len = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
                *pos += 2 + len;
            }
            0xca => *pos += 4,
            0xcb => *pos += 8,
            0xcc | 0xd0 => *pos += 1,
            0xcd | 0xd1 => *pos += 2,
            0xce | 0xd2 => *pos += 4,
            0xcf | 0xd3 => *pos += 8,
            0xd9 => {
                let len = usize::from(src[*pos]);
                *pos += 1 + len;
            }
            0xda => {
                let len = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
                *pos += 2 + len;
            }
            0xdc => {
                let count = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
                *pos += 2;
                for _ in 0..count {
                    skip_mp_val(src, pos);
                }
            }
            other => panic!("unexpected msgpack tag 0x{other:02x}"),
        }
    }

    #[derive(Debug)]
    struct TestResponse {
        request_id: u64,
        status: u64,
        rowcount: i64,
        columns: Option<Vec<String>>,
        arrow_shm: Option<String>,
        err_class: Option<String>,
        err_msg: Option<String>,
        version: u16,
        has_more: bool,
        sqlstate: Option<String>,
    }

    fn decode_test_response(frame: &[u8]) -> TestResponse {
        assert_eq!(frame[0], 0x9c);
        let mut pos = 1;
        let request_id = decode_mp_u64(frame, &mut pos);
        let status = decode_mp_u64(frame, &mut pos);
        let rowcount = decode_mp_i64(frame, &mut pos);
        let columns = decode_mp_opt_str_vec(frame, &mut pos);
        skip_mp_val(frame, &mut pos);
        let arrow_shm = decode_mp_opt_str(frame, &mut pos);
        skip_mp_val(frame, &mut pos);
        let err_class = decode_mp_opt_str(frame, &mut pos);
        let err_msg = decode_mp_opt_str(frame, &mut pos);
        let version = u16::try_from(decode_mp_u64(frame, &mut pos)).unwrap();
        let has_more = match frame[pos] {
            0xc2 => false,
            0xc3 => true,
            other => panic!("unexpected bool tag 0x{other:02x}"),
        };
        pos += 1;
        let sqlstate = decode_mp_opt_str(frame, &mut pos);
        assert_eq!(pos, frame.len());
        TestResponse {
            request_id,
            status,
            rowcount,
            columns,
            arrow_shm,
            err_class,
            err_msg,
            version,
            has_more,
            sqlstate,
        }
    }

    fn build_lz4_arrow_chunk() -> Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("b"),
                    Some("c"),
                    Some("d"),
                    None,
                ])),
            ],
        )
        .expect("record batch");
        let mut writer = StreamWriter::try_new(Vec::new(), schema.as_ref()).expect("ipc writer");
        writer.write(&batch).expect("write batch");
        writer.finish().expect("finish ipc");
        let raw_ipc = writer.into_inner().expect("ipc bytes");
        let mut encoder = FrameEncoder::new(Vec::new());
        encoder.write_all(&raw_ipc).expect("lz4 write");
        Bytes::from(encoder.finish().expect("lz4 finish"))
    }

    #[test]
    fn dialect_metadata_and_capsule_abi() {
        assert_eq!(DIALECT_TAG_DATABRICKS, 13);
        let backend = DatabricksBrokerBackend::new();
        assert_eq!(backend.dialect_tag(), 13);
        assert_eq!(backend.dialect_name(), "databricks");
        assert_eq!(
            DatabricksBrokerDialect.placeholder_style(),
            PlaceholderStyle::QuestionMark
        );
        assert_eq!(
            backend.normalize_statement("SELECT * FROM t WHERE x = $1 AND y = $2"),
            ("SELECT * FROM t WHERE x = ? AND y = ?".to_string(), 2)
        );

        let raw_capsule = new_broker_engine_capsule(Arc::new(DatabricksBrokerBackend::new()));
        // SAFETY: `raw_capsule` is a live ABI v1 capsule constructed immediately above.
        let foreign = unsafe { ForeignEngineCapsule::from_capsule_ptr(&raw_capsule) }
            .expect("import Databricks capsule");
        assert_eq!(foreign.dialect_tag(), 13);
        assert_eq!(foreign.dialect_name(), "databricks");
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn pycapsule_exports_databricks_broker_backend() {
        Python::initialize();
        Python::attach(|py| {
            let cap = broker_engine_capsule(py).expect("create pycapsule");
            let ptr = cap
                .pointer_checked(Some(vertebra_db::BROKER_ENGINE_CAPSULE_NAME))
                .expect("capsule pointer");
            // SAFETY: `ptr` points to a valid `BrokerEngineCapsule` owned by `cap`.
            let foreign = unsafe {
                ForeignEngineCapsule::from_capsule_ptr(
                    ptr.as_ptr().cast::<vertebra_db::BrokerEngineCapsule>(),
                )
            }
            .expect("import from pycapsule");
            assert_eq!(foreign.dialect_tag(), DIALECT_TAG_DATABRICKS);
            assert_eq!(foreign.dialect_name(), "databricks");
        });
    }

    #[test]
    fn dsn_parsing_accepts_valid_and_rejects_invalid_inputs() {
        let (cfg, _) = parse_databricks_broker_dsn(
            "databricks://token:dapi_secret@adb-1234.azuredatabricks.net:443/sql/1.0/warehouses/wh-1?catalog=main&schema=analytics&protocol=rest&disposition=inline&wait_timeout_secs=15&query_timeout_ms=4000",
            4,
        )
        .expect("valid userinfo dsn");
        assert_eq!(cfg.host, "https://adb-1234.azuredatabricks.net:443");
        assert_eq!(cfg.http_path, "/sql/1.0/warehouses/wh-1");
        assert_eq!(cfg.catalog.as_deref(), Some("main"));
        assert_eq!(cfg.schema.as_deref(), Some("analytics"));
        assert_eq!(cfg.protocol, ProtocolMode::Rest);
        assert_eq!(cfg.disposition, ResultDisposition::Inline);
        assert_eq!(cfg.wait_timeout_secs, 15);
        assert_eq!(cfg.query_timeout_ms, Some(4_000));

        let (cfg2, _) = parse_databricks_broker_dsn(
            "databricks://dapi_tok@127.0.0.1:8080?warehouse_id=wh_99&scheme=http",
            2,
        )
        .expect("valid warehouse_id query dsn");
        assert_eq!(cfg2.host, "http://127.0.0.1:8080");
        assert_eq!(cfg2.warehouse_id.as_deref(), Some("wh_99"));
        assert!(cfg2.http_path.is_empty());

        let (cfg3, _) = parse_databricks_broker_dsn(
            "databricks://127.0.0.1:8080?http_path=/sql/1.0/endpoints/ep1&token=dapi_q&scheme=http",
            1,
        )
        .expect("valid http_path query dsn");
        assert_eq!(cfg3.http_path, "/sql/1.0/endpoints/ep1");

        let backend = DatabricksBrokerBackend::new();
        for (dsn, max_size) in [
            ("", 1),
            ("   ", 1),
            ("databricks://tok@host/sql/1.0/warehouses/wh\0bad", 1),
            ("postgres://localhost/db", 1),
            ("https://adb.example.com/sql/1.0/warehouses/wh1", 1),
            ("databricks:///sql/1.0/warehouses/wh1?token=tok", 1),
            ("databricks://tok@host.example.com", 1),
            ("databricks://host.example.com/sql/1.0/warehouses/wh1", 1),
            (
                "databricks://tok@host.example.com/sql/1.0/warehouses/wh1?scheme=ftp",
                1,
            ),
            (
                "databricks://tok@host.example.com/sql/1.0/warehouses/wh1?protocol=grpc",
                1,
            ),
            (
                "databricks://tok@host.example.com/sql/1.0/warehouses/wh1?wait_timeout_secs=3",
                1,
            ),
            (
                "databricks://tok@host.example.com/sql/1.0/warehouses/wh1",
                0,
            ),
        ] {
            assert!(
                backend.open_pool(dsn, max_size).is_err(),
                "expected open_pool({dsn:?}, {max_size}) to fail"
            );
        }
    }

    #[test]
    fn unsupported_pinned_and_executemany_ops_fail_with_not_supported() {
        let backend = DatabricksBrokerBackend::new();
        let pool_id = backend
            .open_pool(
                "databricks://dapi_tok@127.0.0.1:9/sql/1.0/warehouses/wh1?scheme=http",
                2,
            )
            .expect("open pool");

        let begin_resp = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(DbRpcOp::Begin, 1, 0, 1, None, None, 0),
                )
                .expect("begin error frame"),
        );
        assert_eq!(begin_resp.request_id, 1);
        assert_eq!(begin_resp.version, DBRPC_VERSION);
        assert_eq!(begin_resp.status, 1);
        assert_eq!(begin_resp.err_class.as_deref(), Some("NotSupportedError"));

        let many_resp = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(
                        DbRpcOp::ExecuteMany,
                        2,
                        0,
                        0,
                        Some("INSERT INTO t VALUES (?)"),
                        None,
                        0,
                    ),
                )
                .expect("executemany error frame"),
        );
        assert_eq!(many_resp.request_id, 2);
        assert_eq!(many_resp.version, DBRPC_VERSION);
        assert_eq!(many_resp.status, 1);
        assert_eq!(many_resp.err_class.as_deref(), Some("NotSupportedError"));

        let pool = DatabricksBrokerDialect
            .open_pool(
                "databricks://dapi_tok@127.0.0.1:9/sql/1.0/warehouses/wh1?scheme=http",
                1,
            )
            .expect("dialect pool");
        let ctx = BrokerRequestContext {
            pool_id: 1,
            lease_slot: 0,
            lease_generation: 1,
            request_id: 10,
            chunk_rows: 0,
        };
        let mut conn = DatabricksBrokerDialect
            .acquire_native(&pool, ctx)
            .expect("pinned handle");
        for op in [
            BrokerPinnedOp::Begin(None),
            BrokerPinnedOp::Commit,
            BrokerPinnedOp::Rollback,
            BrokerPinnedOp::Savepoint("sp1"),
            BrokerPinnedOp::ReleaseSavepoint("sp1"),
            BrokerPinnedOp::RollbackToSavepoint("sp1"),
            BrokerPinnedOp::ExecuteMany {
                sql: "INSERT INTO t VALUES (1)",
                params: &[],
                named_params: None,
            },
        ] {
            let err = DatabricksBrokerDialect
                .execute_pinned(&pool, &mut conn, op, ctx)
                .expect_err("unsupported pinned op must fail");
            assert_eq!(
                DatabricksBrokerDialect.classify_error(&err),
                ("NotSupportedError", None)
            );
        }

        backend.close_pool(pool_id);
        DatabricksBrokerDialect.close_pool(pool);
    }

    #[test]
    fn error_classification_and_secret_redaction() {
        let auth_err = DatabricksBrokerError::Client(DatabricksError::Auth(
            "rejected Bearer dapi_super_secret_token".into(),
        ));
        let rendered = auth_err.to_string();
        assert!(!rendered.contains("dapi_super_secret_token"));
        assert!(rendered.contains("Bearer [REDACTED]"));

        let cases = [
            (
                DatabricksBrokerError::NotSupported("no savepoints".into()),
                ("NotSupportedError", None),
            ),
            (auth_err, ("OperationalError", None)),
            (
                DatabricksBrokerError::Client(DatabricksError::Http("reset".into())),
                ("ConnectionFailure", None),
            ),
            (
                DatabricksBrokerError::Client(DatabricksError::Cancelled("aborted".into())),
                ("QueryCancelledError", Some("57014".to_string())),
            ),
            (
                DatabricksBrokerError::Client(DatabricksError::Timeout("timed out".into())),
                ("OperationalError", Some("57014".to_string())),
            ),
            (
                DatabricksBrokerError::Client(DatabricksError::InvalidArgument("bad".into())),
                ("InterfaceError", None),
            ),
            (
                DatabricksBrokerError::Client(DatabricksError::Closed),
                ("InterfaceError", None),
            ),
            (
                DatabricksBrokerError::Client(DatabricksError::Codec("bad arrow".into())),
                ("DataError", None),
            ),
            (
                DatabricksBrokerError::Client(DatabricksError::Shm("shm err".into())),
                ("DatabaseError", None),
            ),
            (
                DatabricksBrokerError::Client(DatabricksError::Api {
                    status: 500,
                    error_code: Some("BAD_REQUEST".into()),
                    message: "missing table".into(),
                    sqlstate: Some("42P01".into()),
                    statement_id: Some("stmt-1".into()),
                }),
                ("ProgrammingError", Some("42P01".to_string())),
            ),
            (
                DatabricksBrokerError::Client(DatabricksError::Api {
                    status: 503,
                    error_code: None,
                    message: "warehouse starting".into(),
                    sqlstate: None,
                    statement_id: None,
                }),
                ("OperationalError", None),
            ),
            (
                DatabricksBrokerError::Client(DatabricksError::Thrift {
                    message: "constraint violation".into(),
                    sqlstate: Some("23505".into()),
                    error_code: Some(100),
                }),
                ("IntegrityError", Some("23505".to_string())),
            ),
        ];

        for (err, expected) in cases {
            assert_eq!(DatabricksBrokerDialect.classify_error(&err), expected);
        }
    }

    #[test]
    fn arrow_paging_splits_lz4_chunks_preserves_empty_schema_and_respects_zero_chunk_rows() {
        let lz4_chunk = build_lz4_arrow_chunk();
        let cols_meta = vec![
            crate::codec::DatabricksColumnSchema {
                name: "id".to_string(),
                type_name: "LONG".to_string(),
                type_text: "BIGINT".to_string(),
                position: 0,
                type_precision: None,
                type_scale: None,
                nullable: false,
            },
            crate::codec::DatabricksColumnSchema {
                name: "name".to_string(),
                type_name: "STRING".to_string(),
                type_text: "STRING".to_string(),
                position: 1,
                type_precision: None,
                type_scale: None,
                nullable: true,
            },
        ];

        let mut shm_stream =
            crate::arrow_ipc::DatabricksArrowShmStream::new(&cols_meta).expect("shm stream");
        shm_stream
            .append_compressed_or_raw(&lz4_chunk, true, Some(5))
            .expect("append lz4 chunk");
        let (shm_name, byte_len, row_count, region) = shm_stream.finish().expect("finish shm");
        assert_eq!(row_count, 5);
        // SAFETY: Test holds exclusive access to the finalized unregistered SHM region.
        let slice = unsafe { region.as_slice() };
        let (cols, pages) = split_ipc_into_pages(
            &slice[ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + byte_len],
            2,
        )
        .expect("split pages");
        let _ = release_owned_shm_arrow_region(&shm_name, &region);
        drop(region);
        assert_eq!(cols, vec!["id", "name"]);
        let counts: Vec<usize> = pages.iter().map(|p| p.row_count).collect();
        assert_eq!(counts, vec![2, 2, 1]);

        let empty_stream =
            crate::arrow_ipc::DatabricksArrowShmStream::new(&cols_meta).expect("empty shm stream");
        let (e_name, e_len, e_rows, e_region) = empty_stream.finish().expect("finish empty shm");
        assert_eq!(e_rows, 0);
        // SAFETY: Test holds exclusive access to the finalized unregistered SHM region.
        let e_slice = unsafe { e_region.as_slice() };
        let (e_cols, e_pages) = split_ipc_into_pages(
            &e_slice[ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + e_len],
            2,
        )
        .expect("split empty pages");
        let _ = release_owned_shm_arrow_region(&e_name, &e_region);
        drop(e_region);
        assert_eq!(e_cols, vec!["id", "name"]);
        assert_eq!(e_pages.len(), 1);
        assert_eq!(e_pages[0].row_count, 0);

        let pool = DatabricksBrokerDialect
            .open_pool(
                "databricks://dapi_tok@127.0.0.1:9/sql/1.0/warehouses/wh1?scheme=http",
                1,
            )
            .expect("pool");
        let zero_chunk_req = DbRpcDecodedRequest {
            version: DBRPC_VERSION,
            op: DbRpcOp::Execute,
            request_id: 1,
            lease_slot: 0,
            lease_generation: 0,
            sql: Some("SELECT 1".to_string()),
            params: Vec::new(),
            savepoint: None,
            chunk_rows: 0,
            named_params: None,
        };
        assert!(
            DatabricksBrokerDialect
                .select_arrow_ipc(&pool, None, &zero_chunk_req)
                .expect("chunk_rows=0 returns Ok(None)")
                .is_none()
        );
        let dml_req = DbRpcDecodedRequest {
            sql: Some("INSERT INTO t VALUES (1)".to_string()),
            chunk_rows: 2,
            ..zero_chunk_req
        };
        assert!(
            DatabricksBrokerDialect
                .select_arrow_ipc(&pool, None, &dml_req)
                .expect("DML returns Ok(None)")
                .is_none()
        );
        DatabricksBrokerDialect.close_pool(pool);
    }

    #[test]
    fn mock_rest_server_executes_statements_pages_arrow_chunks_and_cancels() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("test runtime");

        let lz4_chunk = build_lz4_arrow_chunk();
        let slow_entered = Arc::new(AtomicBool::new(false));
        let slow_canceled = Arc::new(AtomicBool::new(false));
        let cancel_hits = Arc::new(AtomicUsize::new(0));
        let auth_headers = Arc::new(Mutex::new(Vec::<String>::new()));

        let slow_entered_srv = Arc::clone(&slow_entered);
        let slow_canceled_srv = Arc::clone(&slow_canceled);
        let cancel_hits_srv = Arc::clone(&cancel_hits);
        let auth_srv = Arc::clone(&auth_headers);

        let (addr, server_handle) = rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind local mock Databricks REST server");
            let addr = listener.local_addr().expect("local addr");
            let handle = tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let lz4_chunk = lz4_chunk.clone();
                    let slow_entered_srv = Arc::clone(&slow_entered_srv);
                    let slow_canceled_srv = Arc::clone(&slow_canceled_srv);
                    let cancel_hits_srv = Arc::clone(&cancel_hits_srv);
                    let auth_srv = Arc::clone(&auth_srv);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let lz4_chunk = lz4_chunk.clone();
                            let slow_entered_srv = Arc::clone(&slow_entered_srv);
                            let slow_canceled_srv = Arc::clone(&slow_canceled_srv);
                            let cancel_hits_srv = Arc::clone(&cancel_hits_srv);
                            let auth_srv = Arc::clone(&auth_srv);
                            async move {
                                let method = req.method().clone();
                                let path = req.uri().path().to_string();
                                if path.starts_with("/api/2.0/")
                                    && let Some(auth) = req
                                        .headers()
                                        .get(http::header::AUTHORIZATION)
                                        .and_then(|v| v.to_str().ok())
                                {
                                    auth_srv.lock().unwrap().push(auth.to_string());
                                }
                                let body_bytes = req
                                    .into_body()
                                    .collect()
                                    .await
                                    .map(|c| c.to_bytes())
                                    .unwrap_or_default();

                                if method == Method::GET && path == "/chunk/0" {
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header(
                                                http::header::CONTENT_TYPE,
                                                "application/octet-stream",
                                            )
                                            .body(Full::new(lz4_chunk))
                                            .unwrap(),
                                    );
                                }

                                if method == Method::POST
                                    && path == "/api/2.0/sql/statements/stmt-slow/cancel"
                                {
                                    cancel_hits_srv.fetch_add(1, Ordering::SeqCst);
                                    slow_canceled_srv.store(true, Ordering::Release);
                                    return Ok(Response::builder()
                                        .status(StatusCode::OK)
                                        .header(http::header::CONTENT_TYPE, "application/json")
                                        .body(Full::new(Bytes::from_static(b"{}")))
                                        .unwrap());
                                }

                                if method == Method::GET
                                    && path == "/api/2.0/sql/statements/stmt-slow"
                                {
                                    let state = if slow_canceled_srv.load(Ordering::Acquire) {
                                        "CANCELED"
                                    } else {
                                        "RUNNING"
                                    };
                                    let resp_json = json!({
                                        "statement_id": "stmt-slow",
                                        "status": { "state": state }
                                    });
                                    return Ok(Response::builder()
                                        .status(StatusCode::OK)
                                        .header(http::header::CONTENT_TYPE, "application/json")
                                        .body(Full::new(Bytes::from(
                                            serde_json::to_vec(&resp_json).unwrap(),
                                        )))
                                        .unwrap());
                                }

                                let payload: Value =
                                    serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
                                let sql = payload
                                    .get("statement")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default();

                                let resp_json = if sql.contains("SLOW_QUERY") {
                                    slow_entered_srv.store(true, Ordering::Release);
                                    json!({
                                        "statement_id": "stmt-slow",
                                        "status": { "state": "PENDING" }
                                    })
                                } else if sql.contains("EMPTY_ROWS") {
                                    json!({
                                        "statement_id": "stmt-empty",
                                        "status": { "state": "SUCCEEDED" },
                                        "manifest": {
                                            "format": "ARROW_STREAM",
                                            "schema": {
                                                "column_count": 2,
                                                "columns": [
                                                    {"name": "id", "type_name": "LONG", "type_text": "BIGINT", "position": 0},
                                                    {"name": "name", "type_name": "STRING", "type_text": "STRING", "position": 1}
                                                ]
                                            },
                                            "total_row_count": 0
                                        },
                                        "result": { "chunk_index": 0 }
                                    })
                                } else if sql.starts_with("INSERT") {
                                    json!({
                                        "statement_id": "stmt-dml",
                                        "status": { "state": "SUCCEEDED" },
                                        "manifest": {
                                            "format": "JSON_ARRAY",
                                            "schema": {
                                                "column_count": 1,
                                                "columns": [
                                                    {"name": "num_affected_rows", "type_name": "LONG", "type_text": "BIGINT", "position": 0}
                                                ]
                                            },
                                            "total_row_count": 1
                                        },
                                        "result": {
                                            "chunk_index": 0,
                                            "data_array": [["4"]]
                                        }
                                    })
                                } else {
                                    json!({
                                        "statement_id": "stmt-arrow",
                                        "status": { "state": "SUCCEEDED" },
                                        "manifest": {
                                            "format": "ARROW_STREAM",
                                            "result_compression": "LZ4_FRAME",
                                            "schema": {
                                                "column_count": 2,
                                                "columns": [
                                                    {"name": "id", "type_name": "LONG", "type_text": "BIGINT", "position": 0},
                                                    {"name": "name", "type_name": "STRING", "type_text": "STRING", "position": 1}
                                                ]
                                            },
                                            "total_row_count": 5,
                                            "total_chunk_count": 1
                                        },
                                        "result": {
                                            "chunk_index": 0,
                                            "external_links": [
                                                {
                                                    "chunk_index": 0,
                                                    "external_link": format!("http://{addr}/chunk/0"),
                                                    "row_count": 5
                                                }
                                            ]
                                        }
                                    })
                                };

                                Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header(http::header::CONTENT_TYPE, "application/json")
                                    .body(Full::new(Bytes::from(
                                        serde_json::to_vec(&resp_json).unwrap(),
                                    )))
                                    .unwrap())
                            }
                        });
                        let _ = http1::Builder::new().serve_connection(io, svc).await;
                    });
                }
            });
            (addr, handle)
        });

        let backend = Arc::new(DatabricksBrokerBackend::new());
        let dsn = format!(
            "databricks://dbx_test_tok@{addr}/sql/1.0/warehouses/wh1?scheme=http&catalog=main&schema=default"
        );
        let pool_id = backend.open_pool(&dsn, 2).expect("open pool");

        let rows_resp = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(
                        DbRpcOp::Execute,
                        20,
                        0,
                        0,
                        Some("SELECT id, name FROM events"),
                        None,
                        0,
                    ),
                )
                .expect("execute rows"),
        );
        assert_eq!(rows_resp.status, 0, "err={:?}", rows_resp.err_msg);
        assert_eq!(rows_resp.rowcount, 5);
        assert_eq!(
            rows_resp.columns.as_deref(),
            Some(&["id".to_string(), "name".to_string()][..])
        );

        let dml_resp = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(
                        DbRpcOp::Execute,
                        21,
                        0,
                        0,
                        Some("INSERT INTO events VALUES (1, 'x')"),
                        None,
                        2,
                    ),
                )
                .expect("execute dml"),
        );
        assert_eq!(dml_resp.status, 0, "err={:?}", dml_resp.err_msg);
        assert_eq!(dml_resp.rowcount, 4);
        assert!(dml_resp.arrow_shm.is_none());

        let mut page_counts = Vec::new();
        let mut collected_ids = Vec::new();
        let mut collected_names = Vec::new();
        let first = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(
                        DbRpcOp::Execute,
                        22,
                        0,
                        0,
                        Some("SELECT id, name FROM events"),
                        None,
                        2,
                    ),
                )
                .expect("execute paged arrow"),
        );
        assert_eq!(first.status, 0, "err={:?}", first.err_msg);
        assert_eq!(
            first.columns.as_deref(),
            Some(&["id".to_string(), "name".to_string()][..])
        );
        let mut cur = first;
        loop {
            let shm_name = cur.arrow_shm.as_deref().expect("arrow shm");
            let ipc = read_shm_arrow_frame(shm_name).expect("read shm arrow");
            let reader = StreamReader::try_new(Cursor::new(ipc), None).expect("reader");
            let mut page_rows = 0usize;
            for batch in reader {
                let batch = batch.expect("batch");
                page_rows += batch.num_rows();
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("int64 id");
                let names = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("utf8 name");
                for i in 0..batch.num_rows() {
                    collected_ids.push(ids.value(i));
                    collected_names.push((!names.is_null(i)).then(|| names.value(i).to_string()));
                }
            }
            assert_eq!(page_rows as i64, cur.rowcount);
            page_counts.push(page_rows);
            if !cur.has_more {
                break;
            }
            cur = decode_test_response(
                &backend
                    .execute(
                        pool_id,
                        &encode_test_request(DbRpcOp::FetchChunk, 22, 0, 0, None, None, 2),
                    )
                    .expect("fetch next arrow page"),
            );
            assert_eq!(cur.status, 0, "err={:?}", cur.err_msg);
        }
        assert_eq!(page_counts, vec![2, 2, 1]);
        assert_eq!(collected_ids, vec![10, 20, 30, 40, 50]);
        assert_eq!(
            collected_names,
            vec![
                Some("a".to_string()),
                Some("b".to_string()),
                Some("c".to_string()),
                Some("d".to_string()),
                None,
            ]
        );

        let empty_resp = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(
                        DbRpcOp::Execute,
                        23,
                        0,
                        0,
                        Some("SELECT id, name FROM EMPTY_ROWS"),
                        None,
                        2,
                    ),
                )
                .expect("execute 0-row arrow"),
        );
        assert_eq!(empty_resp.status, 0, "err={:?}", empty_resp.err_msg);
        assert_eq!(empty_resp.rowcount, 0);
        assert!(!empty_resp.has_more);
        assert_eq!(
            empty_resp.columns.as_deref(),
            Some(&["id".to_string(), "name".to_string()][..])
        );
        let empty_ipc =
            read_shm_arrow_frame(empty_resp.arrow_shm.as_deref().expect("empty shm")).unwrap();
        let empty_reader =
            StreamReader::try_new(Cursor::new(empty_ipc), None).expect("empty reader");
        let empty_schema = empty_reader.schema();
        let empty_schema_cols: Vec<&str> = empty_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(empty_schema_cols, vec!["id", "name"]);

        let backend_bg = Arc::clone(&backend);
        let slow_thread = std::thread::spawn(move || {
            backend_bg
                .execute(
                    pool_id,
                    &encode_test_request(
                        DbRpcOp::Execute,
                        24,
                        0,
                        0,
                        Some("SELECT * FROM SLOW_QUERY"),
                        None,
                        0,
                    ),
                )
                .expect("slow query response")
        });

        let wait_start = Instant::now();
        while !slow_entered.load(Ordering::Acquire) {
            assert!(
                wait_start.elapsed() < Duration::from_secs(5),
                "timed out waiting for slow statement submission"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        std::thread::sleep(Duration::from_millis(25));

        let cancel_resp = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(DbRpcOp::Cancel, 25, 0, 0, None, None, 0),
                )
                .expect("cancel frame"),
        );
        assert_eq!(cancel_resp.status, 0, "err={:?}", cancel_resp.err_msg);

        let slow_resp = decode_test_response(&slow_thread.join().expect("join slow thread"));
        assert_eq!(slow_resp.status, 1);
        assert_eq!(slow_resp.err_class.as_deref(), Some("QueryCancelledError"));
        assert_eq!(slow_resp.sqlstate.as_deref(), Some("57014"));
        assert!(cancel_hits.load(Ordering::SeqCst) >= 1);

        assert!(
            auth_headers
                .lock()
                .unwrap()
                .iter()
                .all(|h| h == "Bearer dbx_test_tok")
        );

        backend.close_pool(pool_id);
        assert_eq!(backend.active_shm_count(), 0);
        assert_eq!(backend.active_cursor_count(), 0);
        server_handle.abort();
    }
}
