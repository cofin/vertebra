//! Native Rust PostgreSQL Protocol 3.0 client and pool extension (`vertebra.db.adapters.postgres._native`).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyCapsule;
use rustc_hash::FxHashMap;
use url::Url;
use vertebra_core::broker::DIALECT_TAG_POSTGRES;
use vertebra_db::broker_state::{
    BrokerDialect, BrokerExecOutcome, BrokerPinnedOp, BrokerRequestContext, BrokerUnpinnedOp,
    GenericBrokerEngine,
};
use vertebra_db::errors::{SqlStateCategory, classify_sqlstate};
#[cfg(feature = "pyo3")]
use vertebra_db::new_broker_engine_pycapsule;
use vertebra_db::runtime::block_on_db;
use vertebra_db::{
    BrokerEngineBackend, BrokerPoolBackend, DbRpcScalar, PlaceholderStyle, normalize_placeholders,
};

use crate::config::{PostgresConfig, RawPostgresOptions};
use crate::errors::PostgresError;
use crate::session::PostgresCancelHandle;

pub mod arrow;
#[cfg(feature = "pyo3")]
pub mod async_client;
pub mod auth;
pub mod bind_plan;
pub mod binding;
pub mod cloud;
pub mod codecs;
pub mod config;
pub mod copy;
pub mod credentials;
#[cfg(feature = "pyo3")]
mod cursor;
pub mod errors;
pub mod extended;
pub mod metadata;
pub mod notifications;
pub mod pipeline;
mod pipeline_guard;
pub mod pool;
pub mod portal;
pub mod protocol;
#[cfg(feature = "pyo3")]
pub mod python_pool;
#[cfg(feature = "pyo3")]
pub mod python_values;
pub mod query;
pub mod replication;
pub mod result;
pub mod session;
#[cfg(feature = "pyo3")]
pub mod sync_client;
pub mod tls;
pub mod transaction;
pub mod types;
#[cfg(feature = "pyo3")]
pub(crate) mod wire_encode;

#[cfg(feature = "pyo3")]
pub use crate::async_client::{
    AsyncPostgresArrowStream, AsyncPostgresCopyIn, AsyncPostgresCopyOut, AsyncPostgresListener,
    AsyncPostgresPortal, SyncPostgresListener,
};
#[cfg(feature = "pyo3")]
pub use crate::replication::AsyncPostgresReplication;
pub use crate::session::statements::{
    CachedStatement, PoolerCapabilities, PoolerMode, StatementCache, StatementKey,
};
pub use crate::session::{CommandBudget, CommandDeadlineGuard};
#[cfg(feature = "pyo3")]
pub use crate::sync_client::{
    SyncPostgresArrowStream, SyncPostgresCopyIn, SyncPostgresCopyOut, SyncPostgresPortal,
};
pub use codecs::{
    CodecContext, decode_value, decode_value_with_catalog, encode_value, encode_value_with_catalog,
    format_for_oid, format_for_oid_with_catalog,
};
pub use copy::{
    BinaryCopyDecoder, BinaryCopyEncoder, COPY_DATA_CHUNK_BYTES, CopyFromStream, CopyOut,
    DEFAULT_MAX_COPY_EXTENSION_BYTES, DEFAULT_MAX_COPY_FIELD_BYTES, DEFAULT_MAX_COPY_ROW_BYTES,
    MAX_COPY_FAIL_REASON_BYTES, PGCOPY_SIGNATURE,
};
pub use extended::{ExtendedQueryCollector, Parameter, PreparedDescription, encode_bind};
pub use metadata::{
    OwnedTextField, OwnedTextResult, ParameterCandidate, ResolvedParameters,
    normalize_materialized_result, resolve_parameter_metadata,
};
pub use pipeline::{
    PipelineBatch, PipelineFailure, PipelineLimits, PipelineOperation, PipelineOutcome,
    SubmittedPipeline,
};
pub use pool::{PoolStats, PooledConnection, PostgresPool, PostgresPoolOptions};
pub use portal::{
    ArrowPortalStream, Portal, PortalEvent, PostgresArrowStream, postgres_error_to_transport,
};
#[cfg(feature = "pyo3")]
pub use python_pool::{AsyncPostgresPool, SyncPostgresPool};
#[cfg(feature = "pyo3")]
pub use python_values::{
    extract_parameters, extract_pg_value, extract_pipeline_operations, pg_value_to_python,
    pipeline_outcomes_to_python, query_result_to_python, server_error_to_python,
};
pub use query::SimpleQueryCollector;
pub use result::{
    Column, Format, PgNumeric, PgValue, QueryResult, TemporalKind, TransactionStatus, VectorKind,
};
pub use transaction::{
    TransactionDisposition, TransactionOwner, TransactionScope, TransactionScopeKind,
    TransactionState,
};
pub use types::{CompositeField, TypeCatalog, TypeInfo, TypeKind};

#[cfg(feature = "pyo3")]
pub use vertebra_db::py_broker::FREE_THREADED;

/// Whether the `vertebra.db.adapters.postgres._native` module requires the GIL on import (`false`).
pub const GIL_USED: bool = false;

/// Parse a PostgreSQL DSN for the shared DBRPC broker backend.
pub fn parse_postgres_broker_dsn(dsn: &str) -> Result<PostgresConfig, String> {
    let trimmed = dsn.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return Err("PostgreSQL DSN must not be empty or contain NUL bytes".to_string());
    }
    if trimmed.eq_ignore_ascii_case(":memory:") || trimmed.starts_with("memory://") {
        return Err(
            "PostgreSQL DSN `memory://` is unsupported; configure a real PostgreSQL endpoint"
                .to_string(),
        );
    }

    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return Err(format!(
            "invalid PostgreSQL DSN `{trimmed}`; expected postgresql:// or postgres://"
        ));
    };
    let lower_scheme = scheme.to_ascii_lowercase();
    let rewritten = match lower_scheme.as_str() {
        "postgresql"
        | "postgres"
        | "postgresql+vertebra"
        | "postgres+vertebra"
        | "postgresql+vertebra_async"
        | "postgres+vertebra_async"
        | "postgresql+asyncpg"
        | "postgres+asyncpg"
        | "postgresql+psycopg"
        | "postgres+psycopg" => format!("postgresql://{rest}"),
        other => return Err(format!("unsupported PostgreSQL DSN scheme `{other}://`")),
    };

    let parsed = match Url::parse(&rewritten) {
        Ok(url) => url,
        Err(url::ParseError::EmptyHost) => {
            let placeholder = if let Some((prefix, suffix)) = rewritten.split_once("@/") {
                format!("{prefix}@localhost/{suffix}")
            } else if let Some((prefix, suffix)) = rewritten.split_once("@?") {
                format!("{prefix}@localhost?{suffix}")
            } else {
                return Err("invalid PostgreSQL DSN: empty host".to_string());
            };
            let candidate =
                Url::parse(&placeholder).map_err(|e| format!("invalid PostgreSQL DSN: {e}"))?;
            let has_unix_host = candidate
                .query_pairs()
                .any(|(k, v)| k.eq_ignore_ascii_case("host") && v.starts_with('/'));
            if !has_unix_host {
                return Err("invalid PostgreSQL DSN: empty host".to_string());
            }
            candidate
        }
        Err(e) => return Err(format!("invalid PostgreSQL DSN: {e}")),
    };
    let user = if parsed.username().is_empty() {
        "postgres".to_string()
    } else {
        parsed.username().to_string()
    };
    let password = parsed.password().map(ToOwned::to_owned);
    let path_db = parsed.path().trim_start_matches('/');
    let database = if path_db.is_empty() {
        "postgres".to_string()
    } else {
        path_db.to_string()
    };

    let mut raw = RawPostgresOptions::new(
        parsed
            .host_str()
            .unwrap_or("localhost")
            .trim_matches(['[', ']']),
        user,
        database,
    );
    raw.password = password;
    raw.port = i64::from(parsed.port().unwrap_or(5432));

    let mut explicit_sslmode: Option<String> = None;
    for (k, v) in parsed.query_pairs() {
        match k.to_ascii_lowercase().as_str() {
            "host" if v.starts_with('/') => {
                raw.unix_socket = Some(v.into_owned());
            }
            "sslmode" if !v.is_empty() => explicit_sslmode = Some(v.into_owned()),
            "tls_profile" if !v.is_empty() => raw.tls_profile = v.into_owned(),
            "application_name" if !v.is_empty() => raw.application_name = v.into_owned(),
            "channel_binding" if !v.is_empty() => raw.channel_binding = v.into_owned(),
            _ => {}
        }
    }
    if let Some(mode) = explicit_sslmode {
        raw.sslmode = mode;
    } else if raw.unix_socket.is_some() {
        raw.sslmode = "disable".to_string();
    }

    if parsed.host_str().is_none_or(str::is_empty) && raw.unix_socket.is_none() {
        return Err("PostgreSQL DSN is missing a host or unix_socket".to_string());
    }

    PostgresConfig::validate(raw).map_err(|e| e.to_string())
}

fn scalar_to_pg_param(scalar: &DbRpcScalar) -> Parameter {
    match scalar {
        DbRpcScalar::Null => Parameter::new(PgValue::Null),
        DbRpcScalar::Bool(b) => Parameter::new(PgValue::Bool(*b)),
        DbRpcScalar::Int(v) => Parameter::new(PgValue::Int8(*v)),
        DbRpcScalar::UInt(v) => match i64::try_from(*v) {
            Ok(i) => Parameter::new(PgValue::Int8(i)),
            Err(_) => Parameter::new(PgValue::Text(v.to_string())),
        },
        DbRpcScalar::Float(v) => Parameter::new(PgValue::Float8(*v)),
        DbRpcScalar::Str(s) => Parameter::new(PgValue::Text(s.clone())),
        DbRpcScalar::Bytes(b) => Parameter::new(PgValue::Bytes(b.clone())),
    }
}

fn pg_value_to_scalar(val: PgValue) -> DbRpcScalar {
    match val {
        PgValue::Null => DbRpcScalar::Null,
        PgValue::Bool(b) => DbRpcScalar::Bool(b),
        PgValue::Int2(v) => DbRpcScalar::Int(i64::from(v)),
        PgValue::Int4(v) => DbRpcScalar::Int(i64::from(v)),
        PgValue::Int8(v) => DbRpcScalar::Int(v),
        PgValue::Float4(v) => DbRpcScalar::Float(f64::from(v)),
        PgValue::Float8(v) => DbRpcScalar::Float(v),
        PgValue::Text(s) => DbRpcScalar::Str(s),
        PgValue::Bytes(b) => DbRpcScalar::Bytes(b),
        PgValue::Numeric(num) => DbRpcScalar::Str(num.to_canonical_string()),
        PgValue::Json(raw) => DbRpcScalar::Str(
            String::from_utf8(raw)
                .unwrap_or_else(|err| String::from_utf8_lossy(err.as_bytes()).into_owned()),
        ),
        other => DbRpcScalar::Str(format!("{other:?}")),
    }
}

fn postgres_error_class(err: &PostgresError) -> &'static str {
    match err {
        PostgresError::Interface(_) => "InterfaceError",
        PostgresError::Data(_) => "DataError",
        PostgresError::Operational(_) | PostgresError::StreamProducer(_) => "OperationalError",
        PostgresError::PoolExhausted(_) => "PoolExhaustedError",
        PostgresError::UnsupportedAuth(_) | PostgresError::UnsupportedFeature(_) => {
            "NotSupportedError"
        }
        PostgresError::Transport(_) | PostgresError::Protocol(_) => "ConnectionFailure",
        PostgresError::Server(srv) => match classify_sqlstate(srv.sqlstate.as_str()) {
            SqlStateCategory::SerializationFailure => "SerializationFailure",
            SqlStateCategory::QueryCancelled => "QueryCancelledError",
            SqlStateCategory::NotSupported => "NotSupportedError",
            SqlStateCategory::ConnectionFailure => "ConnectionFailure",
            SqlStateCategory::Data => "DataError",
            SqlStateCategory::Integrity => "IntegrityError",
            SqlStateCategory::Programming => "ProgrammingError",
            SqlStateCategory::Operational => "OperationalError",
            SqlStateCategory::Database => "DatabaseError",
        },
        PostgresError::AfterCompletion { source, .. }
        | PostgresError::PipelineValidation { source, .. } => postgres_error_class(source),
        PostgresError::PipelineAborted(fail) => postgres_error_class(&fail.first_error),
        PostgresError::Config(_) | PostgresError::Auth(_) => "DatabaseError",
    }
}

fn pg_query_result_to_outcome(qr: QueryResult) -> BrokerExecOutcome {
    if qr.columns.is_empty() {
        BrokerExecOutcome::Count {
            rowcount: i64::try_from(qr.affected_rows).unwrap_or(i64::MAX),
            lastrowid: None,
        }
    } else {
        let cols: Vec<String> = qr.columns.into_iter().map(|c| c.name).collect();
        let all_rows: Vec<Vec<DbRpcScalar>> = qr
            .rows
            .into_iter()
            .map(|row| row.into_iter().map(pg_value_to_scalar).collect())
            .collect();
        let rowcount = if all_rows.is_empty() {
            i64::try_from(qr.affected_rows).unwrap_or(i64::MAX)
        } else {
            i64::try_from(all_rows.len()).unwrap_or(i64::MAX)
        };
        BrokerExecOutcome::Rows {
            rowcount,
            columns: cols,
            rows: all_rows,
        }
    }
}

type UnpinnedPgCancels = FxHashMap<u64, (u32, u64, u64, PostgresCancelHandle)>;

struct PgBrokerPool {
    pool: Arc<PostgresPool>,
    next_cancel_id: AtomicU64,
    unpinned_cancels: Mutex<UnpinnedPgCancels>,
}

struct UnpinnedPgCancelGuard<'a> {
    pool: &'a PgBrokerPool,
    token: u64,
}

impl Drop for UnpinnedPgCancelGuard<'_> {
    fn drop(&mut self) {
        self.pool
            .unpinned_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.token);
    }
}

impl PgBrokerPool {
    fn register_unpinned_cancel(
        &self,
        slot: u32,
        generation: u64,
        request_id: u64,
        handle: PostgresCancelHandle,
    ) -> UnpinnedPgCancelGuard<'_> {
        let token = self.next_cancel_id.fetch_add(1, Ordering::Relaxed);
        self.unpinned_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(token, (slot, generation, request_id, handle));
        UnpinnedPgCancelGuard { pool: self, token }
    }

    fn snapshot_unpinned_cancels(
        &self,
        slot: u32,
        generation: u64,
        request_id: u64,
    ) -> Vec<PostgresCancelHandle> {
        self.unpinned_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .filter(|(s, g, r, _)| {
                unpinned_cancel_matches(*s, *g, *r, slot, generation, request_id)
            })
            .map(|(_, _, _, h)| h.clone())
            .collect()
    }

    fn drain_unpinned_cancels(&self) -> Vec<PostgresCancelHandle> {
        self.unpinned_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain()
            .map(|(_, (_, _, _, h))| h)
            .collect()
    }
}

fn unpinned_cancel_matches(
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

struct PostgresBrokerDialect;

impl BrokerDialect for PostgresBrokerDialect {
    type Pool = PgBrokerPool;
    type Conn = PooledConnection;
    type CancelToken = PostgresCancelHandle;
    type Error = PostgresError;

    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_POSTGRES
    }

    fn dialect_name(&self) -> &'static str {
        "postgresql"
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::DollarNumbered
    }

    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<Arc<Self::Pool>, String> {
        if max_size == 0 {
            return Err("PostgreSQL pool max_size must be >= 1".to_string());
        }
        let cfg = parse_postgres_broker_dsn(dsn)?;
        let pool_max = max_size as usize;
        let opts = PostgresPoolOptions {
            min_size: 1usize.min(pool_max),
            max_size: pool_max,
            ..PostgresPoolOptions::default()
        };
        let pool = PostgresPool::new(cfg, opts).map_err(|e| e.to_string())?;
        Ok(Arc::new(PgBrokerPool {
            pool,
            next_cancel_id: AtomicU64::new(1),
            unpinned_cancels: Mutex::new(FxHashMap::default()),
        }))
    }

    fn begin_close_pool(&self, entry: &Arc<Self::Pool>) {
        let handles = entry.drain_unpinned_cancels();
        if !handles.is_empty() {
            block_on_db(async move {
                for handle in handles {
                    let _ = handle.cancel_with_disposition().await;
                }
            });
        }
    }

    fn close_pool(&self, entry: Arc<Self::Pool>) {
        let handles = entry.drain_unpinned_cancels();
        let pool = Arc::clone(&entry.pool);
        block_on_db(async move {
            for handle in handles {
                let _ = handle.cancel_with_disposition().await;
            }
            let _ = pool.close(Duration::from_secs(5)).await;
        });
    }

    fn acquire_native(
        &self,
        pool: &Arc<Self::Pool>,
        _ctx: BrokerRequestContext,
    ) -> Result<Self::Conn, Self::Error> {
        let pg_pool = Arc::clone(&pool.pool);
        block_on_db(async move { pg_pool.acquire().await })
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
                block_on_db(conn.begin())?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Execute { sql, params, .. } => {
                let (norm_sql, _) = normalize_placeholders(sql, PlaceholderStyle::DollarNumbered);
                let bound: Vec<Parameter> = params.iter().map(scalar_to_pg_param).collect();
                conn.reset_standalone_cancel_for_reuse();
                let qr = block_on_db(conn.query(&norm_sql, &bound, None))?;
                Ok(pg_query_result_to_outcome(qr))
            }
            BrokerPinnedOp::ExecuteMany { .. } => Err(PostgresError::UnsupportedFeature(
                "EXECUTE_MANY is not supported in PostgreSQL broker pool".to_string(),
            )),
            BrokerPinnedOp::Commit => {
                block_on_db(conn.commit())?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Rollback => {
                block_on_db(conn.rollback())?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Savepoint(name) => {
                let stmt = format!("SAVEPOINT {name}");
                block_on_db(conn.simple_query(&stmt))?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::ReleaseSavepoint(name) => {
                let stmt = format!("RELEASE SAVEPOINT {name}");
                block_on_db(conn.simple_query(&stmt))?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::RollbackToSavepoint(name) => {
                let stmt = format!("ROLLBACK TO SAVEPOINT {name}");
                block_on_db(conn.simple_query(&stmt))?;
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
                let (norm_sql, _) = normalize_placeholders(sql, PlaceholderStyle::DollarNumbered);
                let bound: Vec<Parameter> = params.iter().map(scalar_to_pg_param).collect();
                let entry = Arc::clone(pool);
                let qr = block_on_db(async move {
                    let mut conn = entry.pool.acquire().await?;
                    conn.reset_standalone_cancel_for_reuse();
                    let _cancel_guard = entry.register_unpinned_cancel(
                        ctx.lease_slot,
                        ctx.lease_generation,
                        ctx.request_id,
                        conn.postgres_cancel_handle(),
                    );
                    let res = conn.query(&norm_sql, &bound, None).await;
                    drop(_cancel_guard);
                    let _ = conn.release().await;
                    res
                })?;
                Ok(pg_query_result_to_outcome(qr))
            }
            BrokerUnpinnedOp::ExecuteMany { .. } => Err(PostgresError::UnsupportedFeature(
                "EXECUTE_MANY is not supported in PostgreSQL broker pool".to_string(),
            )),
        }
    }

    fn is_connection_broken(&self, _conn: &Self::Conn, err: &Self::Error) -> bool {
        matches!(
            err,
            PostgresError::Transport(_) | PostgresError::Protocol(_)
        )
    }

    fn reset_connection(&self, _pool: &Arc<Self::Pool>, conn: Self::Conn) {
        let _ = block_on_db(conn.release());
    }

    fn discard_connection(&self, _pool: &Arc<Self::Pool>, conn: Self::Conn) {
        let _ = block_on_db(conn.release());
    }

    fn cancel_handle(&self, conn: &Self::Conn) -> Option<Self::CancelToken> {
        Some(conn.postgres_cancel_handle())
    }

    fn trigger_cancel(&self, token: &Self::CancelToken) -> Result<(), Self::Error> {
        let handle = token.clone();
        block_on_db(async move {
            let _ = handle.cancel_with_disposition().await;
        });
        Ok(())
    }

    fn cancel_request(
        &self,
        pool: &Arc<Self::Pool>,
        ctx: BrokerRequestContext,
    ) -> Result<(), Self::Error> {
        let handles =
            pool.snapshot_unpinned_cancels(ctx.lease_slot, ctx.lease_generation, ctx.request_id);
        if !handles.is_empty() {
            block_on_db(async move {
                for handle in handles {
                    let _ = handle.cancel_with_disposition().await;
                }
            });
        }
        Ok(())
    }

    fn classify_error(&self, err: &Self::Error) -> (&'static str, Option<String>) {
        (
            postgres_error_class(err),
            err.sqlstate().map(ToOwned::to_owned),
        )
    }
}

/// Shared-memory broker backend managing broker-hosted `PostgresPool` instances (`DIALECT_TAG_POSTGRES = 1`).
pub struct PostgresBrokerBackend {
    engine: GenericBrokerEngine<PostgresBrokerDialect>,
}

impl Default for PostgresBrokerBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl PostgresBrokerBackend {
    /// Construct a new [`PostgresBrokerBackend`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            engine: GenericBrokerEngine::new(PostgresBrokerDialect),
        }
    }

    /// Return the number of active paged row cursors currently retained by the broker.
    #[must_use]
    pub fn active_cursor_count(&self) -> usize {
        self.engine.active_cursor_count()
    }
}

impl BrokerEngineBackend for PostgresBrokerBackend {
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

impl BrokerPoolBackend for PostgresBrokerBackend {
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

/// Export the `vertebra.BrokerEngineCapsule` PyCapsule for PostgreSQL (`DIALECT_TAG_POSTGRES = 1`).
#[cfg(feature = "pyo3")]
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(PostgresBrokerBackend::new()))
}

#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
fn _postgres(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::py_async::configure_runtime(vertebra_db::py_async::RuntimeConfig {
        label: "postgres",
        default_workers: None,
        max_blocking_threads: None,
    });
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", GIL_USED)?;
    m.add_function(wrap_pyfunction!(broker_engine_capsule, m)?)?;
    m.add_function(wrap_pyfunction!(bind_plan::compile_binds, m)?)?;
    m.add_function(wrap_pyfunction!(bind_plan::plan_param_count, m)?)?;
    sync_client::SyncPostgresClient::register(m)?;
    async_client::AsyncPostgresClient::register(m)?;
    python_pool::register(m)?;
    replication::register_pymodule(m)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::unpinned_cancel_matches;

    #[test]
    fn unpinned_cancel_matches_scopes_generation_zero_and_exact_request_id() {
        assert!(unpinned_cancel_matches(0, 0, 5, 0, 0, 5));
        assert!(!unpinned_cancel_matches(0, 1, 5, 0, 0, 5));
        assert!(!unpinned_cancel_matches(2, 3, 5, 0, 0, 5));
        assert!(!unpinned_cancel_matches(0, 0, 6, 0, 0, 5));

        assert!(unpinned_cancel_matches(1, 2, 9, 1, 2, 9));
        assert!(unpinned_cancel_matches(1, 1, 9, 1, 2, 9));
        assert!(!unpinned_cancel_matches(1, 0, 9, 1, 2, 9));
        assert!(!unpinned_cancel_matches(1, 3, 9, 1, 2, 9));
        assert!(!unpinned_cancel_matches(2, 2, 9, 1, 2, 9));
        assert!(!unpinned_cancel_matches(1, 2, 10, 1, 2, 9));
    }
}
