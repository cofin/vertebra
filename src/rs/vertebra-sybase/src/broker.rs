//! Shared-memory connection lease broker, statement plan cache, and `BrokerEngineBackend` /
//! `BrokerPoolBackend` implementation for `vertebra-sybase` (`DIALECT_TAG_SYBASE = 16`).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
pub use vertebra_core::broker::DIALECT_TAG_SYBASE;
use vertebra_core::broker::{
    LeaseGrant, LeaseTableStats, ShmLeaseTable, ShmStatementCache, StatementCacheStats,
};
use vertebra_core::shm::ShmRegion;
use vertebra_db::broker_state::{
    BrokerDialect, BrokerExecOutcome, BrokerPinnedOp, BrokerRequestContext, BrokerUnpinnedOp,
    GenericBrokerEngine,
};
use vertebra_db::py_async::block_on_db;
use vertebra_db::py_cursor::lock_state;
use vertebra_db::{BrokerEngineBackend, BrokerPoolBackend, DbRpcScalar, PlaceholderStyle};

use crate::codecs::{SybaseCellValue, SybaseQueryResult};
use crate::config::SybaseClientConfig;
use crate::errors::{SybaseError, SybaseErrorKind, is_untyped_dynamic_param_error};
use crate::params::{SybaseParam, requires_language_params, rewrite_sybase_placeholders};
use crate::session::SybaseSession;
use crate::transport::SybaseCancelState;

static NEXT_BROKER_STMT_ID: AtomicU64 = AtomicU64::new(1);

type ActiveUnpinnedCancelMap = HashMap<u64, (Option<(u32, u64)>, Arc<SybaseCancelState>)>;

struct SybaseBrokerPool {
    config: SybaseClientConfig,
    max_size: usize,
    next_cancel_token: AtomicU64,
    active_unpinned: StdMutex<ActiveUnpinnedCancelMap>,
    idle: AsyncMutex<VecDeque<SybaseSession>>,
    permits: Arc<Semaphore>,
    closed: AtomicBool,
}

struct ActiveUnpinnedCancelGuard {
    pool: Arc<SybaseBrokerPool>,
    token: u64,
}

impl Drop for ActiveUnpinnedCancelGuard {
    fn drop(&mut self) {
        let mut guard = lock_state(&self.pool.active_unpinned);
        guard.remove(&self.token);
    }
}

struct PooledSybaseSession {
    pool: Arc<SybaseBrokerPool>,
    session: Option<SybaseSession>,
    dirty: bool,
    _permit: OwnedSemaphorePermit,
}

impl PooledSybaseSession {
    fn session_mut(&mut self) -> &mut SybaseSession {
        self.session.as_mut().expect("pooled session active")
    }

    fn is_broken(&self) -> bool {
        self.dirty || self.session.as_ref().is_none_or(SybaseSession::is_broken)
    }

    fn cancel_state(&self) -> Arc<SybaseCancelState> {
        self.session
            .as_ref()
            .expect("pooled session active")
            .cancel_state()
    }

    async fn release(mut self) {
        if let Some(session) = self.session.take() {
            if self.dirty {
                session.close().await;
            } else {
                self.pool.release(session).await;
            }
        }
    }

    async fn discard(mut self) {
        if let Some(session) = self.session.take() {
            session.close().await;
        }
    }
}

impl Drop for PooledSybaseSession {
    fn drop(&mut self) {
        drop(self.session.take());
    }
}

impl SybaseBrokerPool {
    fn new(config: SybaseClientConfig, max_size: usize) -> Result<Self, SybaseError> {
        if max_size == 0 {
            return Err(SybaseError::config("Sybase pool max_size must be >= 1"));
        }
        config.validate()?;
        Ok(Self {
            config,
            max_size,
            next_cancel_token: AtomicU64::new(1),
            active_unpinned: StdMutex::new(HashMap::new()),
            idle: AsyncMutex::new(VecDeque::with_capacity(max_size)),
            permits: Arc::new(Semaphore::new(max_size)),
            closed: AtomicBool::new(false),
        })
    }

    fn register_unpinned_cancel(
        self: &Arc<Self>,
        lease: Option<(u32, u64)>,
        cancel: Arc<SybaseCancelState>,
    ) -> ActiveUnpinnedCancelGuard {
        let token = self.next_cancel_token.fetch_add(1, Ordering::Relaxed);
        let mut guard = lock_state(&self.active_unpinned);
        guard.insert(token, (lease, cancel));
        ActiveUnpinnedCancelGuard {
            pool: Arc::clone(self),
            token,
        }
    }

    async fn acquire(self: &Arc<Self>) -> Result<PooledSybaseSession, SybaseError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(SybaseError::config("Sybase broker pool is closed"));
        }
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| SybaseError::config("Sybase broker pool is closed"))?;
        if self.closed.load(Ordering::Acquire) {
            return Err(SybaseError::config("Sybase broker pool is closed"));
        }
        let (reused, to_close) = {
            let mut idle = self.idle.lock().await;
            let mut found = None;
            let mut discard = Vec::new();
            while let Some(candidate) = idle.pop_front() {
                if !candidate.is_broken() && !candidate.in_transaction() {
                    found = Some(candidate);
                    break;
                }
                discard.push(candidate);
            }
            (found, discard)
        };
        for broken in to_close {
            broken.close().await;
        }
        let session = match reused {
            Some(s) => {
                s.cancel.clear();
                s
            }
            None => {
                SybaseSession::connect(&self.config, Arc::new(SybaseCancelState::new())).await?
            }
        };
        if self.closed.load(Ordering::Acquire) {
            session.close().await;
            return Err(SybaseError::config("Sybase broker pool is closed"));
        }
        Ok(PooledSybaseSession {
            pool: Arc::clone(self),
            session: Some(session),
            dirty: false,
            _permit: permit,
        })
    }

    async fn release(&self, session: SybaseSession) {
        if self.closed.load(Ordering::Acquire) || session.is_broken() || session.in_transaction() {
            session.close().await;
            return;
        }
        let mut idle = self.idle.lock().await;
        if self.closed.load(Ordering::Acquire) || idle.len() >= self.max_size {
            drop(idle);
            session.close().await;
            return;
        }
        idle.push_back(session);
    }

    fn cancel_unleased(&self) {
        let targets: Vec<Arc<SybaseCancelState>> = {
            let guard = lock_state(&self.active_unpinned);
            guard
                .values()
                .filter(|(lease, _)| lease.is_none())
                .map(|(_, cancel)| Arc::clone(cancel))
                .collect()
        };
        for cancel in targets {
            cancel.trigger();
        }
    }

    fn cancel_leased(&self, slot: u32, generation: u64) {
        let targets: Vec<Arc<SybaseCancelState>> = {
            let guard = lock_state(&self.active_unpinned);
            guard
                .values()
                .filter(|(lease, _)| *lease == Some((slot, generation)))
                .map(|(_, cancel)| Arc::clone(cancel))
                .collect()
        };
        for cancel in targets {
            cancel.trigger();
        }
    }

    fn begin_close(&self) {
        self.closed.store(true, Ordering::Release);
        self.permits.close();
        let targets: Vec<Arc<SybaseCancelState>> = {
            let guard = lock_state(&self.active_unpinned);
            guard
                .values()
                .map(|(_, cancel)| Arc::clone(cancel))
                .collect()
        };
        for cancel in targets {
            cancel.trigger();
        }
    }

    async fn close_all(&self) {
        self.begin_close();
        let idle_sessions: Vec<SybaseSession> = {
            let mut idle = self.idle.lock().await;
            idle.drain(..).collect()
        };
        for session in idle_sessions {
            session.close().await;
        }
    }
}

async fn execute_session_statement(
    sess: &mut SybaseSession,
    sql: &str,
    params: &[SybaseParam],
) -> Result<SybaseQueryResult, SybaseError> {
    if params.is_empty() {
        return sess.execute_language(sql).await;
    }
    if requires_language_params(sql) {
        return sess.execute_language_params(sql, params).await;
    }
    let seq = NEXT_BROKER_STMT_ID.fetch_add(1, Ordering::Relaxed);
    let stmt_id = format!("vtb_b{seq}");
    if let Err(err) = sess.prepare_dynamic(&stmt_id, sql).await {
        if is_untyped_dynamic_param_error(&err) && !sess.is_broken() {
            return sess.execute_language_params(sql, params).await;
        }
        return Err(err);
    }
    let res = sess.execute_dynamic(&stmt_id, params).await;
    if !sess.is_broken() {
        let _ = sess.dealloc_dynamic(&stmt_id).await;
    }
    res
}

fn scalar_to_sybase_param(scalar: &DbRpcScalar) -> SybaseParam {
    match scalar {
        DbRpcScalar::Null => SybaseParam::Null,
        DbRpcScalar::Bool(b) => SybaseParam::Bool(*b),
        DbRpcScalar::Int(v) => SybaseParam::Int64(*v),
        DbRpcScalar::UInt(v) => match i64::try_from(*v) {
            Ok(i) => SybaseParam::Int64(i),
            Err(_) => SybaseParam::String(v.to_string()),
        },
        DbRpcScalar::Float(v) => SybaseParam::Float64(*v),
        DbRpcScalar::Str(s) => SybaseParam::String(s.clone()),
        DbRpcScalar::Bytes(b) => SybaseParam::Bytes(b.clone()),
    }
}

fn sybase_cell_to_scalar(cell: &SybaseCellValue) -> DbRpcScalar {
    match cell {
        SybaseCellValue::Null => DbRpcScalar::Null,
        SybaseCellValue::Bool(b) => DbRpcScalar::Bool(*b),
        SybaseCellValue::Int64(v) => DbRpcScalar::Int(*v),
        SybaseCellValue::UInt64(v) => DbRpcScalar::UInt(*v),
        SybaseCellValue::Float32(v) => DbRpcScalar::Float(f64::from(*v)),
        SybaseCellValue::Float64(v) => DbRpcScalar::Float(*v),
        SybaseCellValue::Decimal(d) => DbRpcScalar::Str(d.format_decimal()),
        SybaseCellValue::String(s) => DbRpcScalar::Str(s.clone()),
        SybaseCellValue::Bytes(b) => DbRpcScalar::Bytes(b.clone()),
        SybaseCellValue::Date(d) => DbRpcScalar::Str(d.to_string()),
        SybaseCellValue::Time(t) => DbRpcScalar::Str(t.to_string()),
        SybaseCellValue::DateTime(dt) => DbRpcScalar::Str(dt.to_string()),
    }
}

fn sybase_error_class(kind: SybaseErrorKind) -> &'static str {
    match kind {
        SybaseErrorKind::Database => "DatabaseError",
        SybaseErrorKind::Interface => "InterfaceError",
        SybaseErrorKind::Data => "DataError",
        SybaseErrorKind::NotFound => "NotFoundError",
        SybaseErrorKind::Operational => "OperationalError",
        SybaseErrorKind::ConnectionFailure => "ConnectionFailure",
        SybaseErrorKind::PoolExhausted => "PoolExhaustedError",
        SybaseErrorKind::QueryCancelled => "QueryCancelledError",
        SybaseErrorKind::SerializationFailure => "SerializationFailure",
        SybaseErrorKind::Integrity => "IntegrityError",
        SybaseErrorKind::Internal => "InternalError",
        SybaseErrorKind::Programming => "ProgrammingError",
        SybaseErrorKind::NotSupported => "NotSupportedError",
    }
}

fn sybase_result_to_outcome(res: SybaseQueryResult) -> BrokerExecOutcome {
    if res.columns.is_empty() {
        BrokerExecOutcome::Count {
            rowcount: res.rows_affected.max(0),
            lastrowid: None,
        }
    } else {
        let cols = res
            .columns
            .iter()
            .enumerate()
            .map(|(idx, c)| {
                if !c.label.is_empty() {
                    c.label.clone()
                } else if !c.name.is_empty() {
                    c.name.clone()
                } else {
                    format!("col_{idx}")
                }
            })
            .collect();
        let rows = res
            .rows
            .iter()
            .map(|r| r.iter().map(sybase_cell_to_scalar).collect())
            .collect();
        BrokerExecOutcome::Rows {
            rowcount: res.rows_affected.max(0),
            columns: cols,
            rows,
        }
    }
}

struct SybaseBrokerDialect {
    stmt_cache: Option<Arc<ShmStatementCache>>,
}

impl SybaseBrokerDialect {
    fn resolve_or_rewrite_sql(&self, raw_sql: &str) -> (String, usize) {
        let dialect = DIALECT_TAG_SYBASE as u8;
        if let Some(ref cache) = self.stmt_cache
            && let Some(entry) = cache.lookup(dialect, raw_sql.as_bytes())
            && let Ok(compiled) = String::from_utf8(entry.compiled_sql)
        {
            return (compiled, usize::from(entry.param_count));
        }
        let (rewritten, count) = rewrite_sybase_placeholders(raw_sql);
        if let Some(ref cache) = self.stmt_cache
            && let Ok(param_count_u16) = u16::try_from(count)
        {
            let _ = cache.insert(
                dialect,
                raw_sql.as_bytes(),
                param_count_u16,
                rewritten.as_bytes(),
                &[],
            );
        }
        (rewritten, count)
    }
}

impl BrokerDialect for SybaseBrokerDialect {
    type Pool = SybaseBrokerPool;
    type Conn = PooledSybaseSession;
    type CancelToken = Arc<SybaseCancelState>;
    type Error = SybaseError;

    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_SYBASE
    }

    fn dialect_name(&self) -> &'static str {
        "sybase"
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::QuestionMark
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        self.resolve_or_rewrite_sql(sql)
    }

    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<Arc<Self::Pool>, String> {
        if max_size == 0 {
            return Err("Sybase pool max_size must be >= 1".to_string());
        }
        let cfg = SybaseClientConfig::from_dsn(dsn).map_err(|e| e.to_string())?;
        let max_size_usize = usize::try_from(max_size).map_err(|e| e.to_string())?;
        let pool = SybaseBrokerPool::new(cfg, max_size_usize).map_err(|e| e.to_string())?;
        Ok(Arc::new(pool))
    }

    fn begin_close_pool(&self, pool: &Arc<Self::Pool>) {
        pool.begin_close();
    }

    fn close_pool(&self, pool: Arc<Self::Pool>) {
        block_on_db(async move {
            pool.close_all().await;
        });
    }

    fn acquire_native(
        &self,
        pool: &Arc<Self::Pool>,
        _ctx: BrokerRequestContext,
    ) -> Result<Self::Conn, Self::Error> {
        let pool = Arc::clone(pool);
        block_on_db(async move { pool.acquire().await })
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
                if let Err(err) = block_on_db(conn.session_mut().begin(None)) {
                    conn.dirty = true;
                    return Err(err);
                }
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Execute { sql, params, .. } => {
                let (rewritten, _) = self.resolve_or_rewrite_sql(sql);
                let bound: Vec<SybaseParam> = params.iter().map(scalar_to_sybase_param).collect();
                let res = block_on_db(execute_session_statement(
                    conn.session_mut(),
                    &rewritten,
                    &bound,
                ))?;
                Ok(sybase_result_to_outcome(res))
            }
            BrokerPinnedOp::ExecuteMany { .. } => Err(SybaseError::new(
                SybaseErrorKind::NotSupported,
                "EXECUTE_MANY is not supported in Sybase broker pool",
                None,
                None,
                false,
            )),
            BrokerPinnedOp::Commit => {
                if let Err(err) = block_on_db(conn.session_mut().commit()) {
                    conn.dirty = true;
                    return Err(err);
                }
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Rollback => {
                if let Err(err) = block_on_db(conn.session_mut().rollback()) {
                    conn.dirty = true;
                    return Err(err);
                }
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Savepoint(name) => {
                block_on_db(conn.session_mut().savepoint(name))?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::ReleaseSavepoint(_) => Err(SybaseError::new(
                SybaseErrorKind::NotSupported,
                "Sybase ASE does not support RELEASE SAVEPOINT",
                None,
                None,
                false,
            )),
            BrokerPinnedOp::RollbackToSavepoint(name) => {
                block_on_db(conn.session_mut().rollback_to_savepoint(name))?;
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
                let (rewritten, _) = self.resolve_or_rewrite_sql(sql);
                let bound: Vec<SybaseParam> = params.iter().map(scalar_to_sybase_param).collect();
                let pool = Arc::clone(pool);
                let unpinned_lease =
                    (ctx.lease_generation > 0).then_some((ctx.lease_slot, ctx.lease_generation));
                let res = block_on_db(async move {
                    let mut pooled = pool.acquire().await?;
                    let cancel_guard =
                        pool.register_unpinned_cancel(unpinned_lease, pooled.cancel_state());
                    let res =
                        execute_session_statement(pooled.session_mut(), &rewritten, &bound).await;
                    drop(cancel_guard);
                    pooled.release().await;
                    res
                })?;
                Ok(sybase_result_to_outcome(res))
            }
            BrokerUnpinnedOp::ExecuteMany { .. } => Err(SybaseError::new(
                SybaseErrorKind::NotSupported,
                "EXECUTE_MANY is not supported in Sybase broker pool",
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
        conn.session.as_ref().map(SybaseSession::cancel_state)
    }

    fn trigger_cancel(&self, token: &Self::CancelToken) -> Result<(), Self::Error> {
        token.trigger();
        Ok(())
    }

    fn clear_cancel(&self, conn: &mut Self::Conn) {
        if let Some(ref sess) = conn.session {
            sess.cancel.clear();
        }
    }

    fn cancel_request(
        &self,
        pool: &Arc<Self::Pool>,
        ctx: BrokerRequestContext,
    ) -> Result<(), Self::Error> {
        if ctx.lease_generation > 0 {
            pool.cancel_leased(ctx.lease_slot, ctx.lease_generation);
        } else {
            pool.cancel_unleased();
        }
        Ok(())
    }

    fn classify_error(&self, err: &Self::Error) -> (&'static str, Option<String>) {
        (sybase_error_class(err.kind), err.sqlstate.clone())
    }
}

/// Shared-memory broker backend managing Sybase connection leases, `?`-rewritten SQL plans, and
/// broker-hosted native session pools.
#[derive(Clone)]
pub struct SybaseBrokerBackend {
    lease_table: Option<Arc<ShmLeaseTable>>,
    stmt_cache: Option<Arc<ShmStatementCache>>,
    engine: Arc<GenericBrokerEngine<SybaseBrokerDialect>>,
}

impl SybaseBrokerBackend {
    /// Initialize a shared-memory [`SybaseBrokerBackend`] with bounded lease slots and statement cache.
    pub fn new(pool_size: u32, max_overflow: u32, stmt_capacity: u32) -> Result<Self, SybaseError> {
        let eff_pool = pool_size.max(1);
        let req_size =
            ShmLeaseTable::required_size_with_statements(eff_pool, max_overflow, stmt_capacity);
        let region = ShmRegion::create(req_size).map_err(|e| {
            SybaseError::config(format!("failed to allocate Sybase broker ShmRegion: {e}"))
        })?;
        let table = ShmLeaseTable::init_in_region_with_statements(
            region,
            eff_pool,
            max_overflow,
            stmt_capacity,
        )?;
        let cache = table.statement_cache().map(Arc::new);
        let engine = Arc::new(GenericBrokerEngine::new(SybaseBrokerDialect {
            stmt_cache: cache.clone(),
        }));
        Ok(Self {
            lease_table: Some(Arc::new(table)),
            stmt_cache: cache,
            engine,
        })
    }

    /// Construct a lightweight capsule backend that manages broker-hosted pools without allocating
    /// a client-side `ShmLeaseTable`.
    #[must_use]
    pub fn new_capsule_backend() -> Self {
        Self {
            lease_table: None,
            stmt_cache: None,
            engine: Arc::new(GenericBrokerEngine::new(SybaseBrokerDialect {
                stmt_cache: None,
            })),
        }
    }

    fn require_lease_table(&self) -> Result<&Arc<ShmLeaseTable>, SybaseError> {
        self.lease_table.as_ref().ok_or_else(|| {
            SybaseError::config("SybaseBrokerBackend capsule instance has no client ShmLeaseTable")
        })
    }

    /// Acquire a connection lease tagged with [`DIALECT_TAG_SYBASE`].
    pub fn acquire_lease(
        &self,
        worker_pid: u32,
        ttl_ns: u64,
        timeout: Duration,
    ) -> Result<LeaseGrant, SybaseError> {
        self.require_lease_table()?
            .acquire(worker_pid, ttl_ns, timeout, u64::from(DIALECT_TAG_SYBASE))
            .map_err(SybaseError::from)
    }

    /// Release a previously acquired connection lease.
    pub fn release_lease(&self, grant: LeaseGrant) -> Result<(), SybaseError> {
        self.require_lease_table()?
            .release(grant.slot_index, grant.generation)
            .map_err(SybaseError::from)
    }

    /// Resolve or rewrite SQL placeholders into `?` form, caching plans under `DIALECT_TAG_SYBASE as u8`.
    pub fn resolve_or_rewrite_sql(&self, raw_sql: &str) -> (String, usize) {
        self.engine.dialect().resolve_or_rewrite_sql(raw_sql)
    }

    /// Return current lease table telemetry counters.
    #[must_use]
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
    #[must_use]
    pub fn statement_cache_stats(&self) -> Option<StatementCacheStats> {
        self.stmt_cache.as_ref().map(|c| c.stats())
    }

    /// Return the broker dialect tag (`DIALECT_TAG_SYBASE = 16`).
    #[must_use]
    pub const fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_SYBASE
    }

    /// Return the broker dialect name (`"sybase"`).
    #[must_use]
    pub const fn dialect(&self) -> &'static str {
        "sybase"
    }
}

impl BrokerEngineBackend for SybaseBrokerBackend {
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

impl BrokerPoolBackend for SybaseBrokerBackend {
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
    use crate::errors::SybaseErrorKind;
    use vertebra_core::dbrpc::DbRpcOp;
    use vertebra_db::dbrpc_test_codec::decode_response;
    use vertebra_db::{DbRpcEncodedResponse, encode_dbrpc_response_frame};

    #[test]
    fn dialect_tag_is_16() {
        assert_eq!(DIALECT_TAG_SYBASE, 16);
        let backend = SybaseBrokerBackend::new_capsule_backend();
        assert_eq!(BrokerEngineBackend::dialect_tag(&backend), 16);
        assert_eq!(BrokerEngineBackend::dialect_name(&backend), "sybase");
    }

    #[test]
    fn lease_exhaustion_and_release_restore_capacity() {
        let broker = SybaseBrokerBackend::new(1, 0, 8).expect("create broker");
        let grant = broker
            .acquire_lease(std::process::id(), 5_000_000_000, Duration::from_millis(25))
            .expect("first acquire");
        assert_eq!(broker.lease_stats().active_leases, 1);

        let exhausted = broker
            .acquire_lease(std::process::id(), 5_000_000_000, Duration::from_millis(25))
            .unwrap_err();
        assert_eq!(exhausted.kind, SybaseErrorKind::PoolExhausted);

        broker.release_lease(grant).expect("release");
        assert_eq!(broker.lease_stats().active_leases, 0);

        let reacquired = broker
            .acquire_lease(std::process::id(), 5_000_000_000, Duration::from_millis(25))
            .expect("reacquire after release");
        broker.release_lease(reacquired).expect("release second");
    }

    #[test]
    fn rewrite_cache_records_hit_on_second_call() {
        let broker = SybaseBrokerBackend::new(1, 0, 16).expect("create broker");
        assert_eq!(
            broker.resolve_or_rewrite_sql("SELECT :x"),
            ("SELECT ?".to_string(), 1)
        );
        assert_eq!(
            broker.resolve_or_rewrite_sql("SELECT :x"),
            ("SELECT ?".to_string(), 1)
        );
        let stats = broker.statement_cache_stats().expect("stats");
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.inserts, 1);
    }

    #[test]
    fn capsule_backend_acquire_lease_returns_interface_error_without_panic() {
        let backend = SybaseBrokerBackend::new_capsule_backend();
        let err = backend
            .acquire_lease(std::process::id(), 1_000_000_000, Duration::from_millis(10))
            .unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Interface);
    }

    fn encode_dbrpc_req(
        op: vertebra_core::dbrpc::DbRpcOp,
        request_id: u64,
        sql: Option<&str>,
    ) -> Vec<u8> {
        vertebra_db::dbrpc_test_codec::encode_request_frame(op, request_id, 0, 0, sql, None)
    }

    fn push_done(buf: &mut Vec<u8>, status: u16, count: i32) {
        buf.push(0xFD);
        buf.extend_from_slice(&status.to_le_bytes());
        buf.extend_from_slice(&0_u16.to_le_bytes());
        buf.extend_from_slice(&count.to_le_bytes());
    }

    fn push_login_ok(buf: &mut Vec<u8>) {
        use crate::tds::login::TDS_LOG_SUCCEED;

        let mut env_db = vec![1, 6];
        env_db.extend_from_slice(b"master");
        env_db.push(0);
        buf.push(0xE3);
        buf.extend_from_slice(&(env_db.len() as u16).to_le_bytes());
        buf.extend_from_slice(&env_db);

        let mut env_pkt = vec![4, 4];
        env_pkt.extend_from_slice(b"4096");
        env_pkt.push(3);
        env_pkt.extend_from_slice(b"512");
        buf.push(0xE3);
        buf.extend_from_slice(&(env_pkt.len() as u16).to_le_bytes());
        buf.extend_from_slice(&env_pkt);

        let mut ack = vec![TDS_LOG_SUCCEED, 5, 0, 0, 0, 3];
        ack.extend_from_slice(b"ASE");
        ack.extend_from_slice(&[16, 0, 0, 0]);
        buf.push(0xAD);
        buf.extend_from_slice(&(ack.len() as u16).to_le_bytes());
        buf.extend_from_slice(&ack);

        push_done(buf, 0, 0);
    }

    #[test]
    fn open_pool_rejects_zero_max_size() {
        let backend = SybaseBrokerBackend::new_capsule_backend();
        let err = backend
            .open_pool("sybase://sa@127.0.0.1:5000/master", 0)
            .unwrap_err();
        assert!(err.contains("max_size must be >= 1"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn broker_pool_honors_max_size_concurrency_cancel_and_close() {
        use std::sync::atomic::AtomicUsize;
        use tokio::net::TcpListener;
        use tokio::sync::Barrier;

        use crate::tds::packet::{
            DEFAULT_MAX_MESSAGE_BYTES, PacketType, TdsPacketStream, write_tds_message,
        };
        use crate::tds::requests::TDS_TOKEN_LANGUAGE;
        use crate::tds::tokens::DoneStatus;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();

        let active_conns = Arc::new(AtomicUsize::new(0));
        let peak_conns = Arc::new(AtomicUsize::new(0));
        let exec_barrier = Arc::new(Barrier::new(2));
        let hold_seen = Arc::new(AtomicUsize::new(0));
        let attn_seen = Arc::new(AtomicUsize::new(0));
        let hold_notify = Arc::new(tokio::sync::Notify::new());

        let active_srv = Arc::clone(&active_conns);
        let peak_srv = Arc::clone(&peak_conns);
        let barrier_srv = Arc::clone(&exec_barrier);
        let hold_seen_srv = Arc::clone(&hold_seen);
        let attn_seen_srv = Arc::clone(&attn_seen);
        let hold_notify_srv = Arc::clone(&hold_notify);

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let cur = active_srv.fetch_add(1, Ordering::SeqCst) + 1;
                peak_srv.fetch_max(cur, Ordering::SeqCst);

                let active_conn = Arc::clone(&active_srv);
                let barrier = Arc::clone(&barrier_srv);
                let hold_cnt = Arc::clone(&hold_seen_srv);
                let attn_cnt = Arc::clone(&attn_seen_srv);
                let hold_wakeup = Arc::clone(&hold_notify_srv);

                tokio::spawn(async move {
                    let mut pkt = TdsPacketStream::new();
                    if let Ok((PacketType::Login, _, _)) = pkt
                        .read_full_message(&mut sock, DEFAULT_MAX_MESSAGE_BYTES)
                        .await
                    {
                        let mut login_reply = Vec::new();
                        push_login_ok(&mut login_reply);
                        if write_tds_message(&mut sock, PacketType::Reply, &login_reply, 512)
                            .await
                            .is_ok()
                        {
                            while let Ok((pt, _, body)) = pkt
                                .read_full_message(&mut sock, DEFAULT_MAX_MESSAGE_BYTES)
                                .await
                            {
                                if pt == PacketType::Attention {
                                    attn_cnt.fetch_add(1, Ordering::SeqCst);
                                    let mut attn_done = Vec::new();
                                    push_done(&mut attn_done, DoneStatus::ATTN, 0);
                                    let _ = write_tds_message(
                                        &mut sock,
                                        PacketType::Reply,
                                        &attn_done,
                                        4096,
                                    )
                                    .await;
                                    continue;
                                }
                                if body.is_empty() || body[0] != TDS_TOKEN_LANGUAGE {
                                    let mut d = Vec::new();
                                    push_done(&mut d, DoneStatus::COUNT, 0);
                                    if write_tds_message(&mut sock, PacketType::Reply, &d, 4096)
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }
                                    continue;
                                }
                                let sql = String::from_utf8_lossy(&body[6..]).into_owned();
                                if sql == "BARRIER_QUERY" {
                                    barrier.wait().await;
                                } else if sql == "HOLD_QUERY" {
                                    hold_cnt.fetch_add(1, Ordering::SeqCst);
                                    hold_wakeup.notify_waiters();
                                    continue;
                                }
                                let mut d = Vec::new();
                                push_done(&mut d, DoneStatus::COUNT, 1);
                                if write_tds_message(&mut sock, PacketType::Reply, &d, 4096)
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                        }
                    }
                    active_conn.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });

        let backend = SybaseBrokerBackend::new_capsule_backend();
        let dsn = format!(
            "sybase://sa@127.0.0.1:{port}/master?password_encryption=disabled&query_timeout_ms=5000"
        );
        let pool_id = backend.open_pool(&dsn, 2).expect("open pool max_size=2");

        let b1 = backend.clone();
        let b2 = backend.clone();
        let f1 = encode_dbrpc_req(DbRpcOp::Execute, 1, Some("BARRIER_QUERY"));
        let f2 = encode_dbrpc_req(DbRpcOp::Execute, 2, Some("BARRIER_QUERY"));
        let h1 = tokio::task::spawn_blocking(move || b1.execute(pool_id, &f1));
        let h2 = tokio::task::spawn_blocking(move || b2.execute(pool_id, &f2));

        let r1 = tokio::time::timeout(Duration::from_secs(3), h1)
            .await
            .expect("concurrent query 1 must not deadlock")
            .expect("join 1")
            .expect("exec 1");
        let r2 = tokio::time::timeout(Duration::from_secs(3), h2)
            .await
            .expect("concurrent query 2 must not deadlock")
            .expect("join 2")
            .expect("exec 2");
        assert_eq!(
            r1,
            encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_count(1, 1, None))
        );
        assert_eq!(
            r2,
            encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_count(2, 1, None))
        );
        assert_eq!(peak_conns.load(Ordering::SeqCst), 2);

        let b_hold1 = backend.clone();
        let b_hold2 = backend.clone();
        let fh1 = encode_dbrpc_req(DbRpcOp::Execute, 3, Some("HOLD_QUERY"));
        let fh2 = encode_dbrpc_req(DbRpcOp::Execute, 4, Some("HOLD_QUERY"));
        let hh1 = tokio::task::spawn_blocking(move || b_hold1.execute(pool_id, &fh1));
        let hh2 = tokio::task::spawn_blocking(move || b_hold2.execute(pool_id, &fh2));

        tokio::time::timeout(Duration::from_secs(3), async {
            while hold_seen.load(Ordering::SeqCst) < 2 {
                hold_notify.notified().await;
            }
        })
        .await
        .expect("both held queries reached server");

        let b_cancel = backend.clone();
        let cancel_frame = encode_dbrpc_req(DbRpcOp::Cancel, 5, None);
        let cancel_resp =
            tokio::task::spawn_blocking(move || b_cancel.execute(pool_id, &cancel_frame))
                .await
                .expect("join cancel")
                .expect("cancel ok");
        assert_eq!(
            cancel_resp,
            encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_count(5, 0, None))
        );

        let c1 = tokio::time::timeout(Duration::from_secs(3), hh1)
            .await
            .expect("cancelled query 1 finishes")
            .expect("join hold 1")
            .expect("exec hold 1");
        let c2 = tokio::time::timeout(Duration::from_secs(3), hh2)
            .await
            .expect("cancelled query 2 finishes")
            .expect("join hold 2")
            .expect("exec hold 2");
        assert_eq!(attn_seen.load(Ordering::SeqCst), 2);
        assert_eq!(decode_response(&c1).status, 1);
        assert_eq!(decode_response(&c2).status, 1);
        assert_eq!(peak_conns.load(Ordering::SeqCst), 2);

        let close_frame = encode_dbrpc_req(DbRpcOp::Close, 6, None);
        let b_close = backend.clone();
        let close_resp =
            tokio::task::spawn_blocking(move || b_close.execute(pool_id, &close_frame))
                .await
                .expect("join close")
                .expect("close ok");
        assert_eq!(
            close_resp,
            encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_count(6, 0, None))
        );

        backend.close_pool(pool_id);
        let after_close = backend
            .execute(
                pool_id,
                &encode_dbrpc_req(DbRpcOp::Execute, 7, Some("SELECT 1")),
            )
            .unwrap_err();
        assert!(after_close.contains("unknown sybase broker pool id"));

        server.abort();
    }
}
