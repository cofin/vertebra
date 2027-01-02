//! `vertebra-mysql` — Standalone PyO3 extension (`vertebra.db.adapters.mysql._native`) for MySQL 8.4/9 and MariaDB.

pub mod arrow_ipc;
pub mod client;
#[cfg(any(test, feature = "test-server"))]
pub mod codecs;
pub mod config;
#[cfg(feature = "pyo3")]
mod cursor;
pub mod errors;
#[cfg(any(test, feature = "test-server"))]
pub mod loopback;
pub mod protocol;

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Params, Value};
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyCapsule;
use vertebra_core::broker::DIALECT_TAG_MYSQL;
use vertebra_db::broker_state::{
    BrokerDialect, BrokerExecOutcome, BrokerPinnedOp, BrokerRequestContext, BrokerUnpinnedOp,
    GenericBrokerEngine,
};
#[cfg(feature = "pyo3")]
use vertebra_db::new_broker_engine_pycapsule;
#[cfg(feature = "pyo3")]
pub use vertebra_db::py_broker::FREE_THREADED;
use vertebra_db::runtime::block_on_db;
use vertebra_db::{BrokerEngineBackend, BrokerPoolBackend, DbRpcScalar, PlaceholderStyle};

use crate::client::{DecodedCell, DecodedResultSet, MySQLClientCore, execute_result_set_on_conn};

pub use arrow_ipc::{
    DEFAULT_MYSQL_ARROW_SHM_CAPACITY, MYSQL_ARROW_DECIMAL_SCALE, MySQLArrowStream,
    MySQLCancelHandle, ShmArrowBatchHandle, decode_arrow_ipc_to_mysql_rows,
    encode_result_set_to_arrow, encode_result_set_to_shm_batches, mysql_error_to_transport,
};
pub use client::MYSQL_COMPLETION_DRAINER_ATTR;
#[cfg(feature = "pyo3")]
pub use client::{AsyncMySQLClient, SyncMySQLClient};
pub use config::{MySQLConnectConfig, MySQLSslMode};
#[cfg(feature = "pyo3")]
pub use errors::map_mysql_error;
pub use errors::{MySQLError, MySQLErrorKind, classify_mysql_error};
#[cfg(feature = "test-server")]
pub use loopback::MySQLWireTestServer;
#[cfg(any(test, feature = "test-server"))]
pub use protocol::{
    HandshakeV10, compute_caching_sha2_scramble_bytes, compute_mysql_native_scramble_bytes,
    decode_mysql_packet, encode_mysql_packet, encrypt_caching_sha2_rsa,
};
pub use protocol::{PlaceholderPlan, normalize_mysql_placeholders, split_sql_statements};

fn scalar_to_mysql_value(scalar: &DbRpcScalar) -> Value {
    match scalar {
        DbRpcScalar::Null => Value::NULL,
        DbRpcScalar::Bool(b) => Value::Int(i64::from(*b)),
        DbRpcScalar::Int(v) => Value::Int(*v),
        DbRpcScalar::UInt(v) => Value::UInt(*v),
        DbRpcScalar::Float(v) => Value::Double(*v),
        DbRpcScalar::Str(s) => Value::Bytes(s.as_bytes().to_vec()),
        DbRpcScalar::Bytes(b) => Value::Bytes(b.clone()),
    }
}

fn mysql_cell_to_scalar(cell: DecodedCell) -> DbRpcScalar {
    match cell {
        DecodedCell::Null => DbRpcScalar::Null,
        DecodedCell::Bool(b) => DbRpcScalar::Bool(b),
        DecodedCell::Int(v) => DbRpcScalar::Int(v),
        DecodedCell::UInt(v) => DbRpcScalar::UInt(v),
        DecodedCell::Float(v) => DbRpcScalar::Float(v),
        DecodedCell::Text(s) | DecodedCell::Decimal(s) | DecodedCell::Json(s) => {
            DbRpcScalar::Str(s)
        }
        DecodedCell::Bytes(b) => DbRpcScalar::Bytes(b),
        DecodedCell::Date(y, m, d) => DbRpcScalar::Str(format!("{y:04}-{m:02}-{d:02}")),
        DecodedCell::DateTime(y, m, d, hh, mm, ss, us) => DbRpcScalar::Str(format!(
            "{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}.{us:06}Z"
        )),
        DecodedCell::Time(is_neg, days, hh, mm, ss, us) => {
            let sign = if is_neg { "-" } else { "" };
            let total_hours = u64::from(days) * 24 + u64::from(hh);
            DbRpcScalar::Str(format!("{sign}{total_hours:02}:{mm:02}:{ss:02}.{us:06}"))
        }
    }
}

enum MySqlBrokerError {
    MySql(MySQLError),
    NotSupported(&'static str),
}

impl fmt::Display for MySqlBrokerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MySql(err) => err.fmt(f),
            Self::NotSupported(msg) => f.write_str(msg),
        }
    }
}

impl From<MySQLError> for MySqlBrokerError {
    fn from(err: MySQLError) -> Self {
        Self::MySql(err)
    }
}

fn mysql_result_set_to_outcome(rs: DecodedResultSet) -> BrokerExecOutcome {
    if rs.columns.is_empty() {
        BrokerExecOutcome::Count {
            rowcount: i64::try_from(rs.affected_rows).unwrap_or(i64::MAX),
            lastrowid: rs.last_insert_id,
        }
    } else {
        let columns = rs.columns.into_iter().map(|(n, _)| n).collect();
        let rows = rs
            .rows
            .into_iter()
            .map(|row| row.into_iter().map(mysql_cell_to_scalar).collect())
            .collect();
        BrokerExecOutcome::Rows {
            rowcount: i64::try_from(rs.affected_rows).unwrap_or(i64::MAX),
            columns,
            rows,
        }
    }
}

fn cancel_lease(ctx: BrokerRequestContext) -> Option<(u32, u64)> {
    (ctx.lease_generation != 0).then_some((ctx.lease_slot, ctx.lease_generation))
}

struct MySqlActiveUnpinned {
    lease: Option<(u32, u64)>,
    conn_id: u32,
}

struct MySqlBrokerPool {
    core: Arc<MySQLClientCore>,
    next_cancel_id: AtomicU64,
    active_unpinned: Mutex<HashMap<u64, MySqlActiveUnpinned>>,
}

impl MySqlBrokerPool {
    fn new(core: Arc<MySQLClientCore>) -> Self {
        Self {
            core,
            next_cancel_id: AtomicU64::new(1),
            active_unpinned: Mutex::new(HashMap::new()),
        }
    }

    fn register_unpinned(
        &self,
        ctx: BrokerRequestContext,
        conn_id: u32,
    ) -> MySqlUnpinnedCancelGuard<'_> {
        let token = self.next_cancel_id.fetch_add(1, Ordering::Relaxed);
        self.active_unpinned
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                token,
                MySqlActiveUnpinned {
                    lease: cancel_lease(ctx),
                    conn_id,
                },
            );
        MySqlUnpinnedCancelGuard { pool: self, token }
    }

    fn snapshot_unpinned(&self, target: Option<(u32, u64)>) -> Vec<u32> {
        self.active_unpinned
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|entry| entry.lease == target)
            .map(|entry| entry.conn_id)
            .collect()
    }
}

struct MySqlUnpinnedCancelGuard<'a> {
    pool: &'a MySqlBrokerPool,
    token: u64,
}

impl Drop for MySqlUnpinnedCancelGuard<'_> {
    fn drop(&mut self) {
        self.pool
            .active_unpinned
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.token);
    }
}

struct MySqlPinnedConn {
    core: Arc<MySQLClientCore>,
    conn: Conn,
    dirty: bool,
}

struct MySQLBrokerDialect;

impl BrokerDialect for MySQLBrokerDialect {
    type Pool = MySqlBrokerPool;
    type Conn = MySqlPinnedConn;
    type CancelToken = (Arc<MySQLClientCore>, u32);
    type Error = MySqlBrokerError;

    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_MYSQL
    }

    fn dialect_name(&self) -> &'static str {
        "mysql"
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::QuestionMark
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        let (norm, plan) = normalize_mysql_placeholders(sql);
        let param_count = match plan {
            PlaceholderPlan::Named(names) => names.len(),
            PlaceholderPlan::Positional => norm.bytes().filter(|&b| b == b'?').count(),
        };
        (norm, param_count)
    }

    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<Arc<Self::Pool>, String> {
        if max_size == 0 {
            return Err("MySQL pool max_size must be >= 1".to_string());
        }
        let pool_max = max_size as usize;
        let pool_min = 1usize.min(pool_max);
        let config = MySQLConnectConfig::from_dsn_and_kwargs(
            dsn,
            None,
            None,
            None,
            None,
            None,
            None,
            Some("prefer"),
            None,
            None,
            None,
            10_000,
            30_000,
            30_000,
            pool_min,
            pool_max,
            128,
            "utf8mb4",
            true,
            None,
            None,
            "PUBLIC",
            false,
            None,
            None,
            None,
        )
        .map_err(|e| e.to_string())?;
        Ok(Arc::new(MySqlBrokerPool::new(MySQLClientCore::new(config))))
    }

    fn close_pool(&self, pool: Arc<Self::Pool>) {
        let core = Arc::clone(&pool.core);
        let _ = block_on_db(async move { core.close().await });
    }

    fn acquire_native(
        &self,
        pool: &Arc<Self::Pool>,
        _ctx: BrokerRequestContext,
    ) -> Result<Self::Conn, Self::Error> {
        let core = Arc::clone(&pool.core);
        let conn = block_on_db(async move { core.acquire_pool_conn().await })?;
        Ok(MySqlPinnedConn {
            core: Arc::clone(&pool.core),
            conn,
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
                let res = block_on_db(conn.conn.query_drop("START TRANSACTION"))
                    .map_err(MySQLError::from);
                if res.is_err() {
                    conn.dirty = true;
                }
                res?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Execute { sql, params, .. } => {
                let (norm_sql, _) = self.normalize_statement(sql);
                let bound = if params.is_empty() {
                    Params::Empty
                } else {
                    Params::Positional(params.iter().map(scalar_to_mysql_value).collect())
                };
                let rs = block_on_db(execute_result_set_on_conn(&mut conn.conn, norm_sql, bound))?;
                Ok(mysql_result_set_to_outcome(rs))
            }
            BrokerPinnedOp::ExecuteMany { .. } => Err(MySqlBrokerError::NotSupported(
                "EXECUTE_MANY is not supported in MySQL broker pool",
            )),
            BrokerPinnedOp::Commit => {
                let res = block_on_db(conn.conn.query_drop("COMMIT")).map_err(MySQLError::from);
                if res.is_err() {
                    conn.dirty = true;
                }
                res?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Rollback => {
                let res = block_on_db(conn.conn.query_drop("ROLLBACK")).map_err(MySQLError::from);
                if res.is_err() {
                    conn.dirty = true;
                }
                res?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Savepoint(name) => {
                let stmt = format!("SAVEPOINT `{name}`");
                block_on_db(conn.conn.query_drop(stmt)).map_err(MySQLError::from)?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::ReleaseSavepoint(name) => {
                let stmt = format!("RELEASE SAVEPOINT `{name}`");
                block_on_db(conn.conn.query_drop(stmt)).map_err(MySQLError::from)?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::RollbackToSavepoint(name) => {
                let stmt = format!("ROLLBACK TO SAVEPOINT `{name}`");
                block_on_db(conn.conn.query_drop(stmt)).map_err(MySQLError::from)?;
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
                let (norm_sql, _) = self.normalize_statement(sql);
                let bound = if params.is_empty() {
                    Params::Empty
                } else {
                    Params::Positional(params.iter().map(scalar_to_mysql_value).collect())
                };
                let pool = Arc::clone(pool);
                let rs = block_on_db(async move {
                    let mut conn = pool.core.acquire_pool_conn().await?;
                    let cancel_guard = pool.register_unpinned(ctx, conn.id());
                    let res = execute_result_set_on_conn(&mut conn, norm_sql, bound).await;
                    drop(cancel_guard);
                    res
                })?;
                Ok(mysql_result_set_to_outcome(rs))
            }
            BrokerUnpinnedOp::ExecuteMany { .. } => Err(MySqlBrokerError::NotSupported(
                "EXECUTE_MANY is not supported in MySQL broker pool",
            )),
        }
    }

    fn is_connection_broken(&self, conn: &Self::Conn, err: &Self::Error) -> bool {
        conn.dirty
            || matches!(
                err,
                MySqlBrokerError::MySql(e) if e.kind == MySQLErrorKind::ConnectionFailure
            )
    }

    fn reset_connection(&self, _pool: &Arc<Self::Pool>, conn: Self::Conn) {
        if conn.dirty {
            let raw = conn.conn;
            let _ = block_on_db(async move { raw.disconnect().await });
        } else {
            block_on_db(async move { drop(conn) });
        }
    }

    fn discard_connection(&self, _pool: &Arc<Self::Pool>, conn: Self::Conn) {
        let raw = conn.conn;
        let _ = block_on_db(async move { raw.disconnect().await });
    }

    fn cancel_handle(&self, conn: &Self::Conn) -> Option<Self::CancelToken> {
        Some((Arc::clone(&conn.core), conn.conn.id()))
    }

    fn trigger_cancel(&self, token: &Self::CancelToken) -> Result<(), Self::Error> {
        let core = Arc::clone(&token.0);
        let conn_id = token.1;
        block_on_db(async move { core.cancel_query_by_id(conn_id).await })?;
        Ok(())
    }

    fn cancel_request(
        &self,
        pool: &Arc<Self::Pool>,
        ctx: BrokerRequestContext,
    ) -> Result<(), Self::Error> {
        let conn_ids = pool.snapshot_unpinned(cancel_lease(ctx));
        if conn_ids.is_empty() {
            return Ok(());
        }
        let core = Arc::clone(&pool.core);
        let first_err = block_on_db(async move {
            let mut first_err = None;
            for conn_id in conn_ids {
                if let Err(err) = core.cancel_query_by_id(conn_id).await
                    && first_err.is_none()
                {
                    first_err = Some(err);
                }
            }
            first_err
        });
        match first_err {
            Some(err) => Err(err.into()),
            None => Ok(()),
        }
    }

    fn classify_error(&self, err: &Self::Error) -> (&'static str, Option<String>) {
        match err {
            MySqlBrokerError::MySql(inner) => {
                let class = match inner.kind {
                    MySQLErrorKind::ImproperConfiguration => "DatabaseError",
                    other => other.as_db_error_class().class_name(),
                };
                (class, inner.sqlstate.clone())
            }
            MySqlBrokerError::NotSupported(_) => ("NotSupportedError", None),
        }
    }
}

/// Shared-memory broker backend managing broker-hosted MySQL pools (`DIALECT_TAG_MYSQL = 2`).
pub struct MySQLBrokerBackend {
    engine: GenericBrokerEngine<MySQLBrokerDialect>,
}

impl Default for MySQLBrokerBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl MySQLBrokerBackend {
    /// Construct a new [`MySQLBrokerBackend`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            engine: GenericBrokerEngine::new(MySQLBrokerDialect),
        }
    }
}

impl BrokerEngineBackend for MySQLBrokerBackend {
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

impl BrokerPoolBackend for MySQLBrokerBackend {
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

/// Export the `vertebra.BrokerEngineCapsule` PyCapsule for MySQL (`DIALECT_TAG_MYSQL = 2`).
#[cfg(feature = "pyo3")]
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(MySQLBrokerBackend::new()))
}

#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
fn _mysql(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::py_async::configure_runtime(vertebra_db::py_async::RuntimeConfig {
        label: "mysql",
        default_workers: None,
        max_blocking_threads: None,
    });
    vertebra_db::install_rustls_provider();
    m.add_function(wrap_pyfunction!(broker_engine_capsule, m)?)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add_class::<SyncMySQLClient>()?;
    m.add_class::<AsyncMySQLClient>()?;
    #[cfg(feature = "test-server")]
    m.add_class::<MySQLWireTestServer>()?;
    m.add_function(wrap_pyfunction!(map_mysql_error, m)?)?;
    cursor::register(m)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unpinned_cancel_registry_isolates_unleased_and_leased_scopes() {
        let pool = MySQLBrokerDialect
            .open_pool("mysql://u:p@127.0.0.1:3306/db", 2)
            .expect("open pool");
        let ctx = |slot, generation| BrokerRequestContext {
            pool_id: 1,
            lease_slot: slot,
            lease_generation: generation,
            request_id: 1,
            chunk_rows: 0,
        };
        let g_unleased = pool.register_unpinned(ctx(0, 0), 11);
        let g_leased = pool.register_unpinned(ctx(2, 1), 22);
        assert_eq!(pool.snapshot_unpinned(None), vec![11]);
        assert_eq!(pool.snapshot_unpinned(Some((2, 1))), vec![22]);
        assert!(pool.snapshot_unpinned(Some((2, 2))).is_empty());
        drop(g_unleased);
        assert!(pool.snapshot_unpinned(None).is_empty());
        drop(g_leased);
        assert!(pool.snapshot_unpinned(Some((2, 1))).is_empty());
        MySQLBrokerDialect.close_pool(pool);
    }
}
