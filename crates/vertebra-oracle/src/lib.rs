//! `vertebra-oracle` crate and `vertebra.db.adapters.oracle._native` PyO3 extension module.

pub mod arrow;
pub use crate::arrow::{OracleArrowStream, oracle_error_to_transport};
pub mod client;
pub mod config;
#[cfg(feature = "pyo3")]
pub mod cursor;
pub mod dialer;
pub mod errors;
pub mod notify;
pub mod pool;
pub mod seps;
pub mod types;

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyCapsule;
use url::Url;
use vertebra_core::broker::DIALECT_TAG_ORACLE;
use vertebra_core::text::first_sql_keyword;
use vertebra_db::broker_state::{
    BrokerDialect, BrokerExecOutcome, BrokerPinnedOp, BrokerRequestContext, BrokerUnpinnedOp,
    GenericBrokerEngine,
};
#[cfg(feature = "pyo3")]
use vertebra_db::new_broker_engine_pycapsule;
use vertebra_db::{
    BrokerEngineBackend, BrokerPoolBackend, DbRpcScalar, PlaceholderStyle, normalize_placeholders,
};

#[cfg(feature = "pyo3")]
use crate::client::{
    AsyncOracleClient, ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED, OraclePipelineOutcome,
    SyncOracleClient,
};
use crate::client::{
    BindArgs, OracleBreakHandle, OracleWorkerHandle, OutBindSpec, WorkerCommand, WorkerReply,
};
use crate::config::{OracleClientConfig, RawOracleOptions};
#[cfg(feature = "pyo3")]
use crate::cursor::OracleOutBindVar;
use crate::errors::{OracleError, OracleErrorKind, classify_oracle_error};
#[cfg(feature = "pyo3")]
use crate::notify::{AsyncOracleListener, OracleNotification, SyncOracleListener};
#[cfg(feature = "pyo3")]
use crate::pool::{AsyncOraclePool, SyncOraclePool};
use crate::pool::{OracleCheckoutRequest, OraclePoolCore, OraclePoolOptions};
use crate::types::OracleCellValue;
#[cfg(feature = "pyo3")]
use crate::types::{OracleColumn, OracleQueryResult};

#[cfg(feature = "pyo3")]
pub use vertebra_db::py_broker::FREE_THREADED;

/// Whether this extension requires the Python GIL (`false` for free-threaded safety).
#[cfg(feature = "pyo3")]
pub const GIL_USED: bool = false;

fn parse_oracle_broker_dsn(dsn: &str) -> Result<OracleClientConfig, String> {
    let trimmed = dsn.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return Err("Oracle DSN must not be empty or contain NUL bytes".to_string());
    }
    if trimmed.eq_ignore_ascii_case(":memory:") || trimmed.eq_ignore_ascii_case("memory") {
        return Err(
            "Oracle DSN `:memory:` is unsupported; configure a real Oracle TNS/EZConnect endpoint"
                .to_string(),
        );
    }

    let mut raw = RawOracleOptions {
        user: None,
        password: None,
        proxy_user: None,
        session_timezone: None,
        dsn: None,
        host: "localhost".to_string(),
        port: 1521,
        service_name: "FREEPDB1".to_string(),
        sid: None,
        tns_admin: None,
        connect_descriptor: None,
        protocol: "tcp".to_string(),
        ssl_server_dn_match: true,
        ssl_server_cert_dn: None,
        tls_profile: "compatible".to_string(),
        wallet_location: None,
        wallet_password: None,
        pem_cert_data: None,
        cwallet_sso_data: None,
        auth_mode: "password".to_string(),
        externalauth: false,
        access_token: None,
        token_auth_options: None,
        cclass: None,
        purity: "SELF".to_string(),
        connection_tag: None,
        stmtcachesize: 64,
        prefetchrows: 256,
        arraysize: 256,
        call_timeout_ms: None,
        connect_timeout: 10.0,
        enable_lowercase_column_names: true,
        client_identifier: None,
        module: None,
        action: None,
        ecid: None,
    };

    if let Some((scheme, _)) = trimmed.split_once("://") {
        let lower_scheme = scheme.to_ascii_lowercase();
        let rewritten = match lower_scheme.as_str() {
            "oracle" | "oracle+thin" | "oracle+vertebra" | "oracle+vertebra_async" => {
                format!("oracle://{}", &trimmed[scheme.len() + 3..])
            }
            other => return Err(format!("unsupported Oracle DSN scheme `{other}://`")),
        };
        let parsed = Url::parse(&rewritten).map_err(|e| format!("invalid Oracle DSN: {e}"))?;
        let host = parsed
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| "Oracle DSN is missing a host".to_string())?;
        raw.host = host.trim_matches(['[', ']']).to_string();
        if let Some(p) = parsed.port() {
            raw.port = i32::from(p);
        }
        if !parsed.username().is_empty() {
            raw.user = Some(parsed.username().to_string());
        }
        if let Some(pw) = parsed.password() {
            raw.password = Some(pw.to_string());
        }
        let svc = parsed.path().trim_start_matches('/');
        if !svc.is_empty() {
            raw.service_name = svc.to_string();
        }
        for (k, v) in parsed.query_pairs() {
            match k.to_ascii_lowercase().as_str() {
                "service_name" if !v.is_empty() => raw.service_name = v.into_owned(),
                "sid" if !v.is_empty() => raw.sid = Some(v.into_owned()),
                "protocol" if !v.is_empty() => raw.protocol = v.into_owned(),
                "purity" if !v.is_empty() => raw.purity = v.into_owned(),
                "auth_mode" if !v.is_empty() => raw.auth_mode = v.into_owned(),
                "externalauth" if !v.is_empty() => {
                    raw.externalauth = v.eq_ignore_ascii_case("true") || v == "1";
                }
                "proxy_user" => raw.proxy_user = Some(v.into_owned()),
                "session_timezone" => raw.session_timezone = Some(v.into_owned()),
                _ => {}
            }
        }
        raw.dsn = Some(trimmed.to_string());
    } else {
        raw.dsn = Some(trimmed.to_string());
    }

    OracleClientConfig::validate(raw).map_err(|e| e.to_string())
}

fn scalar_to_oracle_cell(scalar: &DbRpcScalar) -> OracleCellValue {
    match scalar {
        DbRpcScalar::Null => OracleCellValue::Null,
        DbRpcScalar::Bool(b) => OracleCellValue::Bool(*b),
        DbRpcScalar::Int(v) => OracleCellValue::Int(*v),
        DbRpcScalar::UInt(v) => match i64::try_from(*v) {
            Ok(i) => OracleCellValue::Int(i),
            Err(_) => OracleCellValue::DecimalStr(v.to_string()),
        },
        DbRpcScalar::Float(v) => OracleCellValue::Float(*v),
        DbRpcScalar::Str(s) => OracleCellValue::Str(s.clone()),
        DbRpcScalar::Bytes(b) => OracleCellValue::Bytes(b.clone()),
    }
}

fn oracle_cell_to_scalar(cell: &OracleCellValue) -> DbRpcScalar {
    match cell {
        OracleCellValue::Null => DbRpcScalar::Null,
        OracleCellValue::Bool(b) => DbRpcScalar::Bool(*b),
        OracleCellValue::Int(v) => DbRpcScalar::Int(*v),
        OracleCellValue::Float(v) => DbRpcScalar::Float(*v),
        OracleCellValue::DecimalStr(s) | OracleCellValue::Str(s) => DbRpcScalar::Str(s.clone()),
        OracleCellValue::Bytes(b) | OracleCellValue::Oson(b) => DbRpcScalar::Bytes(b.clone()),
        OracleCellValue::Date { year, month, day } => {
            DbRpcScalar::Str(format!("{year:04}-{month:02}-{day:02}"))
        }
        OracleCellValue::Timestamp {
            year,
            month,
            day,
            hour,
            minute,
            second,
            nanosecond,
            tz_offset_seconds,
        } => DbRpcScalar::Str(match tz_offset_seconds {
            Some(off) => format!(
                "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{nanosecond:09}{:+03}:00",
                off / 3600
            ),
            None => format!(
                "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{nanosecond:09}"
            ),
        }),
        OracleCellValue::Vector(vec) => DbRpcScalar::Str(format!("{vec:?}")),
    }
}

fn oracle_sql_returns_rows(sql: &str) -> bool {
    matches!(
        first_sql_keyword(sql),
        Some(kw) if kw.eq_ignore_ascii_case("SELECT") || kw.eq_ignore_ascii_case("WITH")
    )
}

fn oracle_error_class_and_sqlstate(err: &OracleError) -> (&'static str, Option<String>) {
    match err {
        OracleError::Config(_) | OracleError::Interface(_) => ("InterfaceError", None),
        OracleError::Cancelled(_) => ("QueryCancelledError", Some("57014".to_string())),
        OracleError::PoolExhausted(_) => ("PoolExhaustedError", Some("53300".to_string())),
        OracleError::InvalidIdentifier(_) => ("ProgrammingError", Some("42602".to_string())),
        OracleError::Auth(_) => ("DatabaseError", Some("28P01".to_string())),
        OracleError::Transport { code, message } => {
            let c = classify_oracle_error(*code, message);
            let cls = match c.kind {
                OracleErrorKind::ConnectionFailure => "ConnectionFailure",
                OracleErrorKind::Operational => "OperationalError",
                OracleErrorKind::QueryCancelled => "QueryCancelledError",
                _ => "ConnectionFailure",
            };
            (cls, Some(c.sqlstate.to_string()))
        }
        OracleError::Server { code, message } => {
            let c = classify_oracle_error(Some(*code), message);
            let cls = match c.kind {
                OracleErrorKind::Integrity => "IntegrityError",
                OracleErrorKind::SerializationFailure => "SerializationFailure",
                OracleErrorKind::Operational => "OperationalError",
                OracleErrorKind::ConnectionFailure => "ConnectionFailure",
                OracleErrorKind::QueryCancelled => "QueryCancelledError",
                OracleErrorKind::PoolExhausted => "PoolExhaustedError",
                OracleErrorKind::NotFound => "NotFoundError",
                OracleErrorKind::Data => "DataError",
                OracleErrorKind::Programming => "ProgrammingError",
                OracleErrorKind::Interface => "InterfaceError",
            };
            (cls, Some(c.sqlstate.to_string()))
        }
    }
}

enum OracleBrokerError {
    Oracle(OracleError),
    NotSupported(&'static str),
}

impl fmt::Display for OracleBrokerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Oracle(err) => err.fmt(f),
            Self::NotSupported(msg) => f.write_str(msg),
        }
    }
}

impl From<OracleError> for OracleBrokerError {
    fn from(err: OracleError) -> Self {
        Self::Oracle(err)
    }
}

fn worker_reply_to_outcome(reply: WorkerReply) -> BrokerExecOutcome {
    match reply {
        WorkerReply::QueryOutcome(outcome) => {
            if outcome.columns.is_empty() {
                BrokerExecOutcome::Count {
                    rowcount: i64::try_from(outcome.rowcount).unwrap_or(i64::MAX),
                    lastrowid: None,
                }
            } else {
                let cols = outcome.columns.into_iter().map(|c| c.name).collect();
                let rows = outcome
                    .rows
                    .iter()
                    .map(|r| r.iter().map(oracle_cell_to_scalar).collect())
                    .collect();
                BrokerExecOutcome::Rows {
                    rowcount: i64::try_from(outcome.rowcount).unwrap_or(i64::MAX),
                    columns: cols,
                    rows,
                }
            }
        }
        WorkerReply::RowCount(n) => BrokerExecOutcome::Count {
            rowcount: i64::try_from(n).unwrap_or(i64::MAX),
            lastrowid: None,
        },
        WorkerReply::Unit
        | WorkerReply::Bytes(_)
        | WorkerReply::Columns(_)
        | WorkerReply::ArrowDelivery(_)
        | WorkerReply::PipelineOutcomes(_) => BrokerExecOutcome::Count {
            rowcount: 0,
            lastrowid: None,
        },
    }
}

fn build_oracle_execute_command(norm_sql: String, params: BindArgs) -> WorkerCommand {
    if oracle_sql_returns_rows(&norm_sql) {
        WorkerCommand::Query {
            sql: norm_sql,
            params,
            out_binds: OutBindSpec::None,
            fetch_decimals: false,
            lowercase_column_names: true,
            max_rows: None,
        }
    } else {
        WorkerCommand::Execute {
            sql: norm_sql,
            params,
            out_binds: OutBindSpec::None,
            fetch_decimals: false,
            lowercase_column_names: true,
            suspend_on_success: false,
        }
    }
}

type UnpinnedOracleBreaks = HashMap<u64, (u32, u64, u64, Arc<OracleBreakHandle>)>;

struct OracleBrokerPool {
    core: Arc<OraclePoolCore>,
    next_cancel_id: AtomicU64,
    unpinned_breaks: StdMutex<UnpinnedOracleBreaks>,
}

struct UnpinnedBreakGuard<'a> {
    pool: &'a OracleBrokerPool,
    token: u64,
}

impl Drop for UnpinnedBreakGuard<'_> {
    fn drop(&mut self) {
        self.pool
            .unpinned_breaks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.token);
    }
}

impl OracleBrokerPool {
    fn register_unpinned_break(
        &self,
        slot: u32,
        generation: u64,
        request_id: u64,
        handle: Arc<OracleBreakHandle>,
    ) -> UnpinnedBreakGuard<'_> {
        let token = self.next_cancel_id.fetch_add(1, Ordering::Relaxed);
        self.unpinned_breaks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(token, (slot, generation, request_id, handle));
        UnpinnedBreakGuard { pool: self, token }
    }

    fn break_unpinned(&self, slot: u32, generation: u64, request_id: u64) {
        // Signal before unlocking so UnpinnedBreakGuard cannot drop and return the worker mid-break.
        let guard = self
            .unpinned_breaks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (s, g, r, bh) in guard.values() {
            if unpinned_break_matches(*s, *g, *r, slot, generation, request_id) {
                bh.break_execution();
            }
        }
    }

    fn break_all_unpinned(&self) {
        let handles: Vec<Arc<OracleBreakHandle>> = self
            .unpinned_breaks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain()
            .map(|(_, (_, _, _, bh))| bh)
            .collect();
        for bh in handles {
            bh.break_execution();
        }
    }
}

fn unpinned_break_matches(
    active_slot: u32,
    active_gen: u64,
    active_req: u64,
    slot: u32,
    generation: u64,
    request_id: u64,
) -> bool {
    let scope_matches = if generation == 0 {
        active_gen == 0
    } else {
        active_slot == slot && active_gen > 0 && active_gen <= generation
    };
    scope_matches && active_req == request_id
}

fn is_oracle_worker_broken(worker: &OracleWorkerHandle, err: &OracleError) -> bool {
    worker.is_closed()
        || matches!(err, OracleError::Transport { .. })
        || crate::pool::is_fatal_transport(err)
}

struct OraclePinnedConn {
    worker: Arc<OracleWorkerHandle>,
    dirty: bool,
}

struct OracleBrokerDialect;

impl BrokerDialect for OracleBrokerDialect {
    type Pool = OracleBrokerPool;
    type Conn = OraclePinnedConn;
    type CancelToken = Arc<OracleBreakHandle>;
    type Error = OracleBrokerError;

    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_ORACLE
    }

    fn dialect_name(&self) -> &'static str {
        "oracle"
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::ColonNumbered
    }

    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<Arc<Self::Pool>, String> {
        if max_size == 0 {
            return Err("Oracle pool max_size must be >= 1".to_string());
        }
        let cfg = parse_oracle_broker_dsn(dsn)?;
        let opts = OraclePoolOptions::validate(
            cfg,
            0,
            i64::from(max_size),
            30.0,
            10.0,
            30.0,
            3600.0,
            600.0,
            30.0,
        )
        .map_err(|e| e.to_string())?;
        Ok(Arc::new(OracleBrokerPool {
            core: Arc::new(OraclePoolCore::new(opts)),
            next_cancel_id: AtomicU64::new(1),
            unpinned_breaks: StdMutex::new(HashMap::new()),
        }))
    }

    fn begin_close_pool(&self, pool: &Arc<Self::Pool>) {
        pool.break_all_unpinned();
    }

    fn close_pool(&self, pool: Arc<Self::Pool>) {
        pool.break_all_unpinned();
        let _ = pool.core.close_sync();
    }

    fn acquire_native(
        &self,
        pool: &Arc<Self::Pool>,
        _ctx: BrokerRequestContext,
    ) -> Result<Self::Conn, Self::Error> {
        let worker = pool.core.acquire_sync(OracleCheckoutRequest::default())?;
        Ok(OraclePinnedConn {
            worker,
            dirty: false,
        })
    }

    fn execute_pinned(
        &self,
        _pool: &Arc<Self::Pool>,
        conn: &mut Self::Conn,
        op: BrokerPinnedOp<'_>,
        _ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        match op {
            BrokerPinnedOp::Begin(_) => {
                if let Err(err) = conn.worker.dispatch_sync(WorkerCommand::Begin) {
                    conn.dirty = true;
                    return Err(err.into());
                }
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Execute { sql, params, .. } => {
                let (norm_sql, _) = normalize_placeholders(sql, PlaceholderStyle::ColonNumbered);
                let bind_args =
                    BindArgs::Positional(params.iter().map(scalar_to_oracle_cell).collect());
                let cmd = build_oracle_execute_command(norm_sql, bind_args);
                let reply = conn.worker.dispatch_sync(cmd)?;
                Ok(worker_reply_to_outcome(reply))
            }
            BrokerPinnedOp::ExecuteMany { .. } => Err(OracleBrokerError::NotSupported(
                "EXECUTE_MANY is not supported in Oracle broker pool",
            )),
            BrokerPinnedOp::Commit => {
                if let Err(err) = conn.worker.dispatch_sync(WorkerCommand::Commit) {
                    conn.dirty = true;
                    return Err(err.into());
                }
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Rollback => {
                if let Err(err) = conn.worker.dispatch_sync(WorkerCommand::Rollback) {
                    conn.dirty = true;
                    return Err(err.into());
                }
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Savepoint(name) => {
                conn.worker
                    .dispatch_sync(WorkerCommand::Savepoint(name.to_owned()))?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::ReleaseSavepoint(_) => Err(OracleBrokerError::NotSupported(
                "Oracle does not support RELEASE SAVEPOINT",
            )),
            BrokerPinnedOp::RollbackToSavepoint(name) => {
                conn.worker
                    .dispatch_sync(WorkerCommand::RollbackToSavepoint(name.to_owned()))?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
        }
    }

    fn execute_unpinned(
        &self,
        pool: &Arc<Self::Pool>,
        op: BrokerUnpinnedOp<'_>,
        ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        match op {
            BrokerUnpinnedOp::Execute { sql, params, .. } => {
                let (norm_sql, _) = normalize_placeholders(sql, PlaceholderStyle::ColonNumbered);
                let bind_args =
                    BindArgs::Positional(params.iter().map(scalar_to_oracle_cell).collect());
                let cmd = build_oracle_execute_command(norm_sql, bind_args);
                let worker = pool.core.acquire_sync(OracleCheckoutRequest::default())?;
                let guard = pool.register_unpinned_break(
                    ctx.lease_slot,
                    ctx.lease_generation,
                    ctx.request_id,
                    Arc::clone(worker.break_handle()),
                );
                let res = worker.dispatch_sync(cmd);
                drop(guard);
                let discard = pool.core.is_closed()
                    || worker.is_closed()
                    || matches!(&res, Err(err) if is_oracle_worker_broken(&worker, err));
                let _ = pool.core.release_sync(&worker, None, discard);
                Ok(worker_reply_to_outcome(res?))
            }
            BrokerUnpinnedOp::ExecuteMany { .. } => Err(OracleBrokerError::NotSupported(
                "EXECUTE_MANY is not supported in Oracle broker pool",
            )),
        }
    }

    fn is_connection_broken(&self, conn: &Self::Conn, err: &Self::Error) -> bool {
        conn.dirty
            || conn.worker.is_closed()
            || matches!(
                err,
                OracleBrokerError::Oracle(inner) if is_oracle_worker_broken(&conn.worker, inner)
            )
    }

    fn reset_connection(&self, pool: &Arc<Self::Pool>, conn: Self::Conn) {
        let discard = conn.dirty || pool.core.is_closed() || conn.worker.is_closed();
        let _ = pool.core.release_sync(&conn.worker, None, discard);
    }

    fn discard_connection(&self, pool: &Arc<Self::Pool>, conn: Self::Conn) {
        let _ = pool.core.release_sync(&conn.worker, None, true);
    }

    fn cancel_handle(&self, conn: &Self::Conn) -> Option<Self::CancelToken> {
        Some(Arc::clone(conn.worker.break_handle()))
    }

    fn trigger_cancel(&self, token: &Self::CancelToken) -> Result<(), Self::Error> {
        token.break_execution();
        Ok(())
    }

    fn cancel_request(
        &self,
        pool: &Arc<Self::Pool>,
        ctx: BrokerRequestContext,
    ) -> Result<(), Self::Error> {
        pool.break_unpinned(ctx.lease_slot, ctx.lease_generation, ctx.request_id);
        Ok(())
    }

    fn classify_error(&self, err: &Self::Error) -> (&'static str, Option<String>) {
        match err {
            OracleBrokerError::Oracle(inner) => oracle_error_class_and_sqlstate(inner),
            OracleBrokerError::NotSupported(_) => ("NotSupportedError", None),
        }
    }
}

/// Shared-memory broker backend managing broker-hosted Oracle pools (`DIALECT_TAG_ORACLE = 4`).
pub struct OracleBrokerBackend {
    engine: GenericBrokerEngine<OracleBrokerDialect>,
}

impl Default for OracleBrokerBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl OracleBrokerBackend {
    /// Construct a new [`OracleBrokerBackend`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            engine: GenericBrokerEngine::new(OracleBrokerDialect),
        }
    }
}

impl BrokerEngineBackend for OracleBrokerBackend {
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

impl BrokerPoolBackend for OracleBrokerBackend {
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

/// Export the `vertebra.BrokerEngineCapsule` PyCapsule for Oracle (`DIALECT_TAG_ORACLE = 4`).
#[cfg(feature = "pyo3")]
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(OracleBrokerBackend::new()))
}

#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
pub fn _oracle(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::py_async::configure_runtime(vertebra_db::py_async::RuntimeConfig {
        label: "oracle",
        default_workers: None,
        max_blocking_threads: None,
    });
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", GIL_USED)?;
    m.add(
        "ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED",
        ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED,
    )?;
    m.add_function(wrap_pyfunction!(broker_engine_capsule, m)?)?;
    m.add_class::<OracleColumn>()?;
    m.add_class::<OracleQueryResult>()?;
    m.add_class::<OraclePipelineOutcome>()?;
    m.add_class::<OracleNotification>()?;
    m.add_class::<AsyncOracleListener>()?;
    m.add_class::<SyncOracleListener>()?;
    m.add_class::<SyncOracleClient>()?;
    m.add_class::<AsyncOracleClient>()?;
    m.add_class::<SyncOraclePool>()?;
    m.add_class::<AsyncOraclePool>()?;
    m.add_class::<OracleOutBindVar>()?;
    cursor::register(m)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::unpinned_break_matches;

    #[test]
    fn unpinned_break_matches_scopes_generation_zero_and_exact_request_id() {
        assert!(unpinned_break_matches(0, 0, 5, 0, 0, 5));
        assert!(!unpinned_break_matches(0, 1, 5, 0, 0, 5));
        assert!(!unpinned_break_matches(0, 0, 6, 0, 0, 5));
        assert!(unpinned_break_matches(1, 2, 9, 1, 2, 9));
        assert!(unpinned_break_matches(1, 1, 9, 1, 2, 9));
        assert!(!unpinned_break_matches(1, 0, 9, 1, 2, 9));
        assert!(!unpinned_break_matches(2, 2, 9, 1, 2, 9));
        assert!(!unpinned_break_matches(1, 2, 10, 1, 2, 9));
    }
}
