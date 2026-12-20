//! Shared-memory connection lease broker and seqlock statement plan cache for `vertebra-mssql`.
//!
//! Coordinates cross-worker connection slot leases (`ShmLeaseTable`) and caches `@P1`-rewritten
//! SQL plans in `ShmStatementCache` under [`DIALECT_TAG_MSSQL`] (`5`).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
pub use vertebra_core::broker::DIALECT_TAG_MSSQL;
use vertebra_core::broker::{
    LeaseGrant, LeaseTableStats, ShmLeaseTable, ShmStatementCache, StatementCacheStats,
};
use vertebra_core::shm::ShmRegion;
use vertebra_core::text::classify_mssql_statement;
use vertebra_db::Connection;
use vertebra_db::broker_state::{
    BrokerDialect, BrokerExecOutcome, BrokerPinnedOp, BrokerRequestContext, BrokerUnpinnedOp,
    GenericBrokerEngine,
};
use vertebra_db::py_async::block_on_db;
use vertebra_db::{
    BrokerEngineBackend, BrokerPoolBackend, DbRpcScalar, PlaceholderStyle,
    rewrite_mssql_placeholders,
};

use crate::codecs::{MssqlCellValue, MssqlQueryResult, format_numeric};
use crate::config::MssqlClientConfig;
use crate::errors::{MssqlError, MssqlErrorKind};
use crate::params::MssqlParam;
use crate::transport::{MssqlCancelHandle, MssqlSession};

struct ActiveCancel {
    lease: Option<(u32, u64)>,
    handle: MssqlCancelHandle,
}

fn cancel_lease(ctx: BrokerRequestContext) -> Option<(u32, u64)> {
    (ctx.lease_generation != 0).then_some((ctx.lease_slot, ctx.lease_generation))
}

struct MssqlBrokerPool {
    config: MssqlClientConfig,
    idle: AsyncMutex<VecDeque<MssqlSession>>,
    permits: Arc<Semaphore>,
    closed: AtomicBool,
    next_cancel_id: AtomicU64,
    active_cancels: StdMutex<HashMap<u64, ActiveCancel>>,
}

struct PinnedMssqlCancel {
    handle: StdMutex<Option<MssqlCancelHandle>>,
}

impl PinnedMssqlCancel {
    fn new(handle: MssqlCancelHandle) -> Self {
        Self {
            handle: StdMutex::new(Some(handle)),
        }
    }

    fn trigger(&self) {
        let guard = self
            .handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(ref handle) = *guard {
            handle.trigger_now();
        }
    }

    fn invalidate_and_disarm(&self) {
        let taken = self
            .handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(handle) = taken {
            handle.disarm();
        }
    }
}

struct PooledMssqlGuard {
    pool: Arc<MssqlBrokerPool>,
    session: Option<MssqlSession>,
    permit: Option<OwnedSemaphorePermit>,
    pinned_cancel: Arc<PinnedMssqlCancel>,
}

impl PooledMssqlGuard {
    fn session_mut(&mut self) -> &mut MssqlSession {
        self.session
            .as_mut()
            .expect("PooledMssqlGuard session already released")
    }

    fn is_broken(&self) -> bool {
        self.session.as_ref().is_none_or(Connection::is_broken)
    }

    async fn release(mut self) {
        self.pinned_cancel.invalidate_and_disarm();
        let sess = self.session.take();
        let permit = self.permit.take();
        if let Some(sess) = sess {
            self.pool.release_session(sess).await;
        }
        drop(permit);
    }

    async fn discard(mut self) {
        self.pinned_cancel.invalidate_and_disarm();
        let sess = self.session.take();
        let permit = self.permit.take();
        if let Some(sess) = sess {
            let _ = sess.close().await;
        }
        drop(permit);
    }
}

impl MssqlBrokerPool {
    fn new(config: MssqlClientConfig) -> Self {
        let max_size = usize::try_from(config.pool_size.max(1)).unwrap_or(1);
        Self {
            config,
            idle: AsyncMutex::new(VecDeque::with_capacity(max_size)),
            permits: Arc::new(Semaphore::new(max_size)),
            closed: AtomicBool::new(false),
            next_cancel_id: AtomicU64::new(1),
            active_cancels: StdMutex::new(HashMap::new()),
        }
    }

    async fn acquire_session(self: &Arc<Self>) -> Result<PooledMssqlGuard, MssqlError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(MssqlError::config("MSSQL broker pool is closed"));
        }
        let permit = match tokio::time::timeout(
            self.config.connect_timeout,
            Arc::clone(&self.permits).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) => return Err(MssqlError::config("MSSQL broker pool is closed")),
            Err(_) => {
                return Err(MssqlError::pool_exhausted(
                    "timed out waiting for available MSSQL broker session",
                ));
            }
        };
        if self.closed.load(Ordering::Acquire) {
            drop(permit);
            return Err(MssqlError::config("MSSQL broker pool is closed"));
        }
        let mut stale_sessions = Vec::new();
        let mut reused = None;
        {
            let mut idle = self.idle.lock().await;
            while let Some(sess) = idle.pop_front() {
                if sess.is_broken() || sess.in_transaction() {
                    stale_sessions.push(sess);
                } else {
                    reused = Some(sess);
                    break;
                }
            }
        }
        for stale in stale_sessions {
            let _ = stale.close().await;
        }
        let sess = match reused {
            Some(sess) => sess,
            None => match MssqlSession::connect(&self.config).await {
                Ok(sess) => sess,
                Err(err) => {
                    drop(permit);
                    return Err(err);
                }
            },
        };
        let cancel_handle = sess.mssql_cancel_handle();
        cancel_handle.disarm();
        Ok(PooledMssqlGuard {
            pool: Arc::clone(self),
            session: Some(sess),
            permit: Some(permit),
            pinned_cancel: Arc::new(PinnedMssqlCancel::new(cancel_handle)),
        })
    }

    async fn release_session(&self, sess: MssqlSession) {
        sess.mssql_cancel_handle().disarm();
        if !sess.is_broken() && !sess.in_transaction() && !self.closed.load(Ordering::Acquire) {
            let mut idle = self.idle.lock().await;
            if !self.closed.load(Ordering::Acquire) {
                idle.push_back(sess);
                return;
            }
        }
        let _ = sess.close().await;
    }

    fn register_unpinned_cancel(
        &self,
        ctx: BrokerRequestContext,
        handle: MssqlCancelHandle,
    ) -> UnpinnedCancelGuard<'_> {
        let token = self.next_cancel_id.fetch_add(1, Ordering::Relaxed);
        self.active_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                token,
                ActiveCancel {
                    lease: cancel_lease(ctx),
                    handle,
                },
            );
        UnpinnedCancelGuard { pool: self, token }
    }

    fn cancel_unpinned(&self, ctx: BrokerRequestContext) {
        let target = cancel_lease(ctx);
        // Signal before unlocking so the guard cannot retire and recycle a session mid-cancel.
        let active = self
            .active_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for cancel in active.values() {
            if cancel.lease == target {
                cancel.handle.trigger_now();
            }
        }
    }

    fn begin_close(&self) {
        self.closed.store(true, Ordering::Release);
        self.permits.close();
        let active = self
            .active_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for cancel in active.values() {
            cancel.handle.trigger_now();
        }
    }

    async fn close(&self) {
        self.begin_close();
        self.active_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        let drained: Vec<MssqlSession> = {
            let mut idle = self.idle.lock().await;
            idle.drain(..).collect()
        };
        for sess in drained {
            let _ = sess.close().await;
        }
    }
}

struct UnpinnedCancelGuard<'a> {
    pool: &'a MssqlBrokerPool,
    token: u64,
}

impl Drop for UnpinnedCancelGuard<'_> {
    fn drop(&mut self) {
        let registration = self
            .pool
            .active_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.token);
        if let Some(cancel) = registration {
            // A cancellation racing a completed query must not arm the next borrower.
            cancel.handle.disarm();
        }
    }
}

fn scalar_to_mssql_param(scalar: &DbRpcScalar) -> MssqlParam {
    match scalar {
        DbRpcScalar::Null => MssqlParam::null(),
        DbRpcScalar::Bool(b) => MssqlParam::Bool(*b),
        DbRpcScalar::Int(v) => MssqlParam::I64(*v),
        DbRpcScalar::UInt(v) => match i64::try_from(*v) {
            Ok(i) => MssqlParam::I64(i),
            Err(_) => MssqlParam::String(v.to_string()),
        },
        DbRpcScalar::Float(v) => MssqlParam::F64(*v),
        DbRpcScalar::Str(s) => MssqlParam::String(s.clone()),
        DbRpcScalar::Bytes(b) => MssqlParam::Bytes(b.clone()),
    }
}

fn mssql_cell_to_scalar(cell: &MssqlCellValue) -> DbRpcScalar {
    match cell {
        MssqlCellValue::Null => DbRpcScalar::Null,
        MssqlCellValue::Bool(b) => DbRpcScalar::Bool(*b),
        MssqlCellValue::Int64(v) => DbRpcScalar::Int(*v),
        MssqlCellValue::Float64(v) => DbRpcScalar::Float(*v),
        MssqlCellValue::String(s) | MssqlCellValue::Xml(s) => DbRpcScalar::Str(s.clone()),
        MssqlCellValue::Bytes(b) => DbRpcScalar::Bytes(b.clone()),
        MssqlCellValue::Decimal(d) => DbRpcScalar::Str(format_numeric(*d)),
        MssqlCellValue::Uuid(u) => DbRpcScalar::Str(u.to_string()),
        MssqlCellValue::Date(d) => DbRpcScalar::Str(d.to_string()),
        MssqlCellValue::Time(t) => DbRpcScalar::Str(t.to_string()),
        MssqlCellValue::DateTime(dt) => DbRpcScalar::Str(dt.to_string()),
        MssqlCellValue::DateTimeOffset(dto) => DbRpcScalar::Str(dto.to_rfc3339()),
    }
}

fn mssql_sql_returns_rows(sql: &str) -> bool {
    classify_mssql_statement(sql).0
}

fn mssql_error_class(kind: MssqlErrorKind) -> &'static str {
    match kind {
        MssqlErrorKind::Database => "DatabaseError",
        MssqlErrorKind::Interface => "InterfaceError",
        MssqlErrorKind::Data => "DataError",
        MssqlErrorKind::NotFound => "NotFoundError",
        MssqlErrorKind::Operational => "OperationalError",
        MssqlErrorKind::ConnectionFailure => "ConnectionFailure",
        MssqlErrorKind::PoolExhausted => "PoolExhaustedError",
        MssqlErrorKind::QueryCancelled => "QueryCancelledError",
        MssqlErrorKind::SerializationFailure => "SerializationFailure",
        MssqlErrorKind::Integrity => "IntegrityError",
        MssqlErrorKind::Internal => "InternalError",
        MssqlErrorKind::Programming => "ProgrammingError",
        MssqlErrorKind::NotSupported => "NotSupportedError",
    }
}

fn query_result_to_outcome(res: MssqlQueryResult) -> BrokerExecOutcome {
    let cols = res.columns.into_iter().map(|c| c.name).collect();
    let rows = res
        .rows
        .iter()
        .map(|r| r.iter().map(mssql_cell_to_scalar).collect())
        .collect();
    BrokerExecOutcome::Rows {
        rowcount: i64::try_from(res.rows_affected).unwrap_or(i64::MAX),
        columns: cols,
        rows,
    }
}

struct MssqlBrokerDialect {
    stmt_cache: Option<Arc<ShmStatementCache>>,
}

impl MssqlBrokerDialect {
    fn resolve_or_rewrite_sql(&self, raw_sql: &str) -> (String, usize) {
        let dialect = DIALECT_TAG_MSSQL as u8;
        if let Some(ref cache) = self.stmt_cache
            && let Some(entry) = cache.lookup(dialect, raw_sql.as_bytes())
            && let Ok(compiled) = String::from_utf8(entry.compiled_sql)
        {
            return (compiled, usize::from(entry.param_count));
        }
        let (owned, count) = rewrite_mssql_placeholders(raw_sql);
        if let Some(ref cache) = self.stmt_cache
            && let Ok(param_count_u16) = u16::try_from(count)
        {
            let _ = cache.insert(
                dialect,
                raw_sql.as_bytes(),
                param_count_u16,
                owned.as_bytes(),
                &[],
            );
        }
        (owned, count)
    }
}

impl BrokerDialect for MssqlBrokerDialect {
    type Pool = MssqlBrokerPool;
    type Conn = PooledMssqlGuard;
    type CancelToken = Arc<PinnedMssqlCancel>;
    type Error = MssqlError;

    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_MSSQL
    }

    fn dialect_name(&self) -> &'static str {
        "mssql"
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::QuestionMark
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        self.resolve_or_rewrite_sql(sql)
    }

    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<Arc<Self::Pool>, String> {
        if max_size == 0 {
            return Err("MSSQL pool max_size must be >= 1".to_string());
        }
        let mut cfg = MssqlClientConfig::from_dsn(dsn).map_err(|e| e.to_string())?;
        cfg.pool_size = max_size;
        cfg.validate().map_err(|e| e.to_string())?;
        Ok(Arc::new(MssqlBrokerPool::new(cfg)))
    }

    fn begin_close_pool(&self, pool: &Arc<Self::Pool>) {
        pool.begin_close();
    }

    fn close_pool(&self, pool: Arc<Self::Pool>) {
        block_on_db(async move {
            pool.close().await;
        });
    }

    fn acquire_native(
        &self,
        pool: &Arc<Self::Pool>,
        _ctx: BrokerRequestContext,
    ) -> Result<Self::Conn, Self::Error> {
        let pool = Arc::clone(pool);
        block_on_db(async move { pool.acquire_session().await })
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
                block_on_db(conn.session_mut().begin_transaction(None))?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Execute { sql, params, .. } => {
                let (compiled_sql, _) = self.resolve_or_rewrite_sql(sql);
                let returns_rows = mssql_sql_returns_rows(&compiled_sql);
                let bound: Vec<MssqlParam> = params.iter().map(scalar_to_mssql_param).collect();
                let sess = conn.session_mut();
                block_on_db(async move {
                    if returns_rows {
                        sess.execute_query(&compiled_sql, &bound)
                            .await
                            .map(query_result_to_outcome)
                    } else {
                        sess.execute_dml(&compiled_sql, &bound)
                            .await
                            .map(|affected| BrokerExecOutcome::Count {
                                rowcount: i64::try_from(affected).unwrap_or(i64::MAX),
                                lastrowid: None,
                            })
                    }
                })
            }
            BrokerPinnedOp::ExecuteMany { .. } => Err(MssqlError::new(
                MssqlErrorKind::NotSupported,
                "EXECUTE_MANY is not supported in MSSQL broker pool",
                None,
                None,
                false,
            )),
            BrokerPinnedOp::Commit => {
                if conn.is_broken() {
                    return Err(MssqlError::new(
                        MssqlErrorKind::ConnectionFailure,
                        "cannot COMMIT: pinned MSSQL session is broken",
                        Some("08001"),
                        None,
                        true,
                    ));
                }
                block_on_db(conn.session_mut().commit_transaction())?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Rollback => {
                if !conn.is_broken() {
                    block_on_db(conn.session_mut().rollback_transaction())?;
                }
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Savepoint(sp) => {
                block_on_db(conn.session_mut().save_transaction(sp))?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::ReleaseSavepoint(_) => Err(MssqlError::new(
                MssqlErrorKind::NotSupported,
                "SQL Server does not support RELEASE SAVEPOINT",
                None,
                None,
                false,
            )),
            BrokerPinnedOp::RollbackToSavepoint(sp) => {
                block_on_db(conn.session_mut().rollback_to_savepoint(sp))?;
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
                let (compiled_sql, _) = self.resolve_or_rewrite_sql(sql);
                let returns_rows = mssql_sql_returns_rows(&compiled_sql);
                let bound: Vec<MssqlParam> = params.iter().map(scalar_to_mssql_param).collect();
                let pool = Arc::clone(pool);
                block_on_db(async move {
                    let mut pooled = pool.acquire_session().await?;
                    let guard = pool
                        .register_unpinned_cancel(ctx, pooled.session_mut().mssql_cancel_handle());
                    let res = if returns_rows {
                        pooled
                            .session_mut()
                            .execute_query(&compiled_sql, &bound)
                            .await
                            .map(query_result_to_outcome)
                    } else {
                        pooled
                            .session_mut()
                            .execute_dml(&compiled_sql, &bound)
                            .await
                            .map(|affected| BrokerExecOutcome::Count {
                                rowcount: i64::try_from(affected).unwrap_or(i64::MAX),
                                lastrowid: None,
                            })
                    };
                    drop(guard);
                    pooled.release().await;
                    res
                })
            }
            BrokerUnpinnedOp::ExecuteMany { .. } => Err(MssqlError::new(
                MssqlErrorKind::NotSupported,
                "EXECUTE_MANY is not supported in MSSQL broker pool",
                None,
                None,
                false,
            )),
        }
    }

    fn is_connection_broken(&self, conn: &Self::Conn, _err: &Self::Error) -> bool {
        conn.is_broken()
    }

    fn reset_connection(&self, _pool: &Arc<Self::Pool>, conn: Self::Conn) {
        block_on_db(conn.release());
    }

    fn discard_connection(&self, _pool: &Arc<Self::Pool>, conn: Self::Conn) {
        block_on_db(conn.discard());
    }

    fn cancel_handle(&self, conn: &Self::Conn) -> Option<Self::CancelToken> {
        conn.session
            .is_some()
            .then(|| Arc::clone(&conn.pinned_cancel))
    }

    fn trigger_cancel(&self, token: &Self::CancelToken) -> Result<(), Self::Error> {
        token.trigger();
        Ok(())
    }

    fn clear_cancel(&self, conn: &mut Self::Conn) {
        conn.pinned_cancel.invalidate_and_disarm();
    }

    fn cancel_request(
        &self,
        pool: &Arc<Self::Pool>,
        ctx: BrokerRequestContext,
    ) -> Result<(), Self::Error> {
        pool.cancel_unpinned(ctx);
        Ok(())
    }

    fn classify_error(&self, err: &Self::Error) -> (&'static str, Option<String>) {
        (mssql_error_class(err.kind), err.sqlstate.clone())
    }
}

/// Shared-memory broker backend managing MSSQL connection leases, `@P1` statement plans, and
/// broker-hosted TDS connection pools.
#[derive(Clone)]
pub struct MssqlBrokerBackend {
    lease_table: Option<Arc<ShmLeaseTable>>,
    stmt_cache: Option<Arc<ShmStatementCache>>,
    engine: Arc<GenericBrokerEngine<MssqlBrokerDialect>>,
}

impl MssqlBrokerBackend {
    /// Initialize a new in-process/shared-memory [`MssqlBrokerBackend`].
    pub fn new(pool_size: u32, max_overflow: u32, stmt_capacity: u32) -> Result<Self, MssqlError> {
        let eff_pool = pool_size.max(1);
        let req_size =
            ShmLeaseTable::required_size_with_statements(eff_pool, max_overflow, stmt_capacity);
        let region = ShmRegion::create(req_size).map_err(|e| {
            MssqlError::config(format!("failed to allocate MSSQL broker ShmRegion: {e}"))
        })?;
        let table = ShmLeaseTable::init_in_region_with_statements(
            region,
            eff_pool,
            max_overflow,
            stmt_capacity,
        )?;
        let cache = table.statement_cache().map(Arc::new);
        let engine = Arc::new(GenericBrokerEngine::new(MssqlBrokerDialect {
            stmt_cache: cache.clone(),
        }));
        Ok(Self {
            lease_table: Some(Arc::new(table)),
            stmt_cache: cache,
            engine,
        })
    }

    /// Construct a lightweight capsule backend that manages broker-hosted TDS pools lazily without
    /// eagerly allocating a client-side `ShmLeaseTable`.
    #[must_use]
    pub fn new_capsule_backend() -> Self {
        Self {
            lease_table: None,
            stmt_cache: None,
            engine: Arc::new(GenericBrokerEngine::new(MssqlBrokerDialect {
                stmt_cache: None,
            })),
        }
    }

    fn require_lease_table(&self) -> Result<&Arc<ShmLeaseTable>, MssqlError> {
        self.lease_table.as_ref().ok_or_else(|| {
            MssqlError::config("MssqlBrokerBackend capsule instance has no client ShmLeaseTable")
        })
    }

    /// Acquire a connection lease from the shared-memory broker table.
    pub fn acquire_lease(
        &self,
        worker_pid: u32,
        ttl_ns: u64,
        timeout: Duration,
    ) -> Result<LeaseGrant, MssqlError> {
        self.require_lease_table()?
            .acquire(worker_pid, ttl_ns, timeout, u64::from(DIALECT_TAG_MSSQL))
            .map_err(MssqlError::from)
    }

    /// Release a previously acquired connection lease.
    pub fn release_lease(&self, grant: LeaseGrant) -> Result<(), MssqlError> {
        self.require_lease_table()?
            .release(grant.slot_index, grant.generation)
            .map_err(MssqlError::from)
    }

    /// Look up or compile a SQL statement into `@P1` form, storing it in the seqlock statement cache
    /// under [`DIALECT_TAG_MSSQL`] when it fits within a 224-byte slot.
    pub fn resolve_or_rewrite_sql(&self, raw_sql: &str) -> (String, usize) {
        self.engine.dialect().resolve_or_rewrite_sql(raw_sql)
    }

    /// Return current lease table telemetry counters.
    pub fn lease_stats(&self) -> LeaseTableStats {
        match self.lease_table.as_ref() {
            Some(table) => table.stats(),
            None => LeaseTableStats {
                pool_size: 0,
                max_overflow: 0,
                active_leases: 0,
                primary_in_use: 0,
                overflow_in_use: 0,
                waiting_threads: 0,
                quarantined: 0,
                total_acquired: 0,
                total_released: 0,
                total_expired: 0,
                total_timeouts: 0,
                total_reclaimed: 0,
                total_quarantined: 0,
                total_disposed: 0,
            },
        }
    }

    /// Return current statement cache telemetry counters, if statement caching is enabled.
    pub fn statement_cache_stats(&self) -> Option<StatementCacheStats> {
        self.stmt_cache.as_ref().map(|c| c.stats())
    }

    /// Return the broker dialect tag (`DIALECT_TAG_MSSQL = 5`).
    pub const fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_MSSQL
    }

    /// Return the broker dialect name (`"mssql"`).
    pub const fn dialect(&self) -> &'static str {
        "mssql"
    }
}

impl BrokerEngineBackend for MssqlBrokerBackend {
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

impl BrokerPoolBackend for MssqlBrokerBackend {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unpinned_cancels_isolate_leases_and_retire_before_reuse() {
        use crate::transport::MssqlCancelState;

        let pool = MssqlBrokerPool::new(MssqlClientConfig::default());
        let ctx = |lease_slot, lease_generation| BrokerRequestContext {
            pool_id: 1,
            lease_slot,
            lease_generation,
            request_id: 1,
            chunk_rows: 0,
        };
        let leased = Arc::new(MssqlCancelState::new());
        let unleased = Arc::new(MssqlCancelState::new());
        let guard =
            pool.register_unpinned_cancel(ctx(3, 2), MssqlCancelHandle::new(leased.clone()));
        let _unleased =
            pool.register_unpinned_cancel(ctx(0, 0), MssqlCancelHandle::new(unleased.clone()));

        pool.cancel_unpinned(ctx(4, 2));
        pool.cancel_unpinned(ctx(3, 1));
        assert!(!leased.take_armed());
        assert!(!unleased.take_armed());
        pool.cancel_unpinned(ctx(3, 0));
        assert!(unleased.take_armed());
        assert!(!leased.take_armed());
        pool.cancel_unpinned(ctx(3, 2));
        assert!(leased.take_armed());
        assert!(!unleased.take_armed());

        pool.cancel_unpinned(ctx(3, 2));
        drop(guard);
        pool.cancel_unpinned(ctx(3, 2));
        assert!(!leased.take_armed());
    }

    #[test]
    fn broker_backend_caches_rewritten_mssql_statements_and_tracks_leases() {
        let broker = MssqlBrokerBackend::new(2, 1, 16).expect("create broker");
        let (sql1, count1) = broker
            .resolve_or_rewrite_sql("SELECT id, name FROM users WHERE id = $1 AND active = ?");
        assert_eq!(
            sql1,
            "SELECT id, name FROM users WHERE id = @P1 AND active = @P2"
        );
        assert_eq!(count1, 2);

        let (sql2, count2) = broker
            .resolve_or_rewrite_sql("SELECT id, name FROM users WHERE id = $1 AND active = ?");
        assert_eq!(sql2, sql1);
        assert_eq!(count2, 2);

        let cache_stats = broker.statement_cache_stats().expect("cache stats");
        assert_eq!(cache_stats.hits, 1);
        assert_eq!(cache_stats.inserts, 1);

        let grant = broker
            .acquire_lease(std::process::id(), 5_000_000_000, Duration::from_millis(50))
            .expect("acquire lease");
        assert_eq!(broker.lease_stats().active_leases, 1);
        broker.release_lease(grant).expect("release lease");
        assert_eq!(broker.lease_stats().active_leases, 0);
    }

    #[test]
    fn mssql_sql_returns_rows_handles_comments_quotes_and_output() {
        assert!(mssql_sql_returns_rows("/* lead */ SELECT 1"));
        assert!(mssql_sql_returns_rows(
            "WITH cte AS (SELECT 1) SELECT * FROM cte"
        ));
        assert!(mssql_sql_returns_rows(
            "INSERT INTO t OUTPUT INSERTED.id VALUES (1)"
        ));
        assert!(!mssql_sql_returns_rows("INSERT INTO t VALUES (' OUTPUT ')"));
        assert!(!mssql_sql_returns_rows(
            "UPDATE t SET t.output = 1 WHERE t.output = 2"
        ));
    }

    #[test]
    fn pinned_mssql_cancel_invalidate_disarms_and_blocks_late_trigger() {
        let state = Arc::new(crate::transport::MssqlCancelState::new());
        let pinned = PinnedMssqlCancel::new(MssqlCancelHandle::new(Arc::clone(&state)));
        pinned.trigger();
        pinned.invalidate_and_disarm();
        assert!(!state.take_armed());
        pinned.trigger();
        assert!(!state.take_armed());
    }
}
