//! Shared-memory connection lease broker and seqlock statement plan cache for `vertebra-db2`.
//!
//! Coordinates cross-worker connection slot leases (`ShmLeaseTable`), caches `?` placeholder
//! counts in `ShmStatementCache` under [`DIALECT_TAG_DB2`] (`15`), and exports the
//! `BrokerEngineBackend` / `BrokerPoolBackend` contract for `vertebra.BrokerEngineCapsule`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub use vertebra_core::broker::DIALECT_TAG_DB2;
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

use crate::codecs::{Db2CellValue, Db2Param, count_qmark_placeholders};
use crate::config::parse_db2_dsn;
use crate::errors::{Db2Error, Db2ErrorKind};
use crate::pool::{Db2PoolCore, Db2PoolSettings, PooledDb2Connection};
use crate::runner::{Db2StatementOutcome, Db2StatementRunner};
use crate::transport::Db2CancelHandle;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum CancelScope {
    Unleased,
    Pinned { slot: u32, generation: u64 },
}

impl CancelScope {
    fn for_request(slot: u32, generation: u64) -> Self {
        if generation > 0 {
            Self::Pinned { slot, generation }
        } else {
            Self::Unleased
        }
    }
}

type ActiveCancelMap = HashMap<CancelScope, Vec<(u64, Db2CancelHandle)>>;

#[derive(Default)]
struct CancelRegistry {
    next_token: AtomicU64,
    by_scope: Mutex<ActiveCancelMap>,
}

struct ActiveCancelGuard {
    registry: Arc<CancelRegistry>,
    scope: CancelScope,
    token: u64,
}

impl CancelRegistry {
    fn register(
        self: &Arc<Self>,
        scope: CancelScope,
        handle: Db2CancelHandle,
    ) -> ActiveCancelGuard {
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        let mut guard = lock_state(&self.by_scope);
        guard.entry(scope).or_default().push((token, handle));
        ActiveCancelGuard {
            registry: Arc::clone(self),
            scope,
            token,
        }
    }

    fn snapshot(&self, scope: CancelScope) -> Vec<Db2CancelHandle> {
        let guard = lock_state(&self.by_scope);
        guard
            .get(&scope)
            .map(|entries| entries.iter().map(|(_, handle)| handle.clone()).collect())
            .unwrap_or_default()
    }

    fn snapshot_all(&self) -> Vec<Db2CancelHandle> {
        let guard = lock_state(&self.by_scope);
        guard
            .values()
            .flat_map(|entries| entries.iter().map(|(_, handle)| handle.clone()))
            .collect()
    }

    fn clear(&self) {
        lock_state(&self.by_scope).clear();
    }
}

impl Drop for ActiveCancelGuard {
    fn drop(&mut self) {
        let mut guard = lock_state(&self.registry.by_scope);
        if let Some(entries) = guard.get_mut(&self.scope) {
            entries.retain(|(token, _)| *token != self.token);
            if entries.is_empty() {
                guard.remove(&self.scope);
            }
        }
    }
}

fn scalar_to_db2_param(scalar: &DbRpcScalar) -> Db2Param {
    match scalar {
        DbRpcScalar::Null => Db2Param::Null,
        DbRpcScalar::Bool(b) => Db2Param::Bool(*b),
        DbRpcScalar::Int(v) => Db2Param::Int64(*v),
        DbRpcScalar::UInt(v) => match i64::try_from(*v) {
            Ok(i) => Db2Param::Int64(i),
            Err(_) => Db2Param::Decimal(v.to_string()),
        },
        DbRpcScalar::Float(v) => Db2Param::Float64(*v),
        DbRpcScalar::Str(s) => Db2Param::String(s.clone()),
        DbRpcScalar::Bytes(b) => Db2Param::Bytes(b.clone()),
    }
}

fn db2_cell_to_scalar(cell: &Db2CellValue) -> Result<DbRpcScalar, Db2Error> {
    match cell {
        Db2CellValue::Null => Ok(DbRpcScalar::Null),
        Db2CellValue::Bool(b) => Ok(DbRpcScalar::Bool(*b)),
        Db2CellValue::Int64(v) => Ok(DbRpcScalar::Int(*v)),
        Db2CellValue::Float64(v) => Ok(DbRpcScalar::Float(*v)),
        Db2CellValue::Decimal(s) | Db2CellValue::String(s) => Ok(DbRpcScalar::Str(s.clone())),
        Db2CellValue::Bytes(b) => Ok(DbRpcScalar::Bytes(b.clone())),
        Db2CellValue::Date(d) => Ok(DbRpcScalar::Str(d.to_string())),
        Db2CellValue::Time(t) => Ok(DbRpcScalar::Str(t.to_string())),
        Db2CellValue::Timestamp(dt) => Ok(DbRpcScalar::Str(dt.to_string())),
        Db2CellValue::Lob(lob) => Err(Db2Error::data(format!(
            "unmaterialized Db2 progressive LOB (byte_length={}, sql_type=0x{:02x}) cannot be encoded as DBRPC scalar",
            lob.byte_length, lob.sql_type
        ))),
    }
}

fn db2_error_class(kind: Db2ErrorKind) -> &'static str {
    match kind {
        Db2ErrorKind::Database => "DatabaseError",
        Db2ErrorKind::Interface => "InterfaceError",
        Db2ErrorKind::Data => "DataError",
        Db2ErrorKind::NotFound => "NotFoundError",
        Db2ErrorKind::Operational => "OperationalError",
        Db2ErrorKind::ConnectionFailure => "ConnectionFailure",
        Db2ErrorKind::PoolExhausted => "PoolExhaustedError",
        Db2ErrorKind::QueryCancelled => "QueryCancelledError",
        Db2ErrorKind::SerializationFailure => "SerializationFailure",
        Db2ErrorKind::Integrity => "IntegrityError",
        Db2ErrorKind::Internal => "InternalError",
        Db2ErrorKind::Programming => "ProgrammingError",
        Db2ErrorKind::NotSupported => "NotSupportedError",
    }
}

fn db2_outcome_to_broker(outcome: Db2StatementOutcome) -> Result<BrokerExecOutcome, Db2Error> {
    if outcome.has_result_set {
        let cols = outcome.columns.into_iter().map(|c| c.name).collect();
        let mut rows = Vec::with_capacity(outcome.rows.len());
        for row in &outcome.rows {
            let mut scalars = Vec::with_capacity(row.len());
            for cell in row {
                scalars.push(db2_cell_to_scalar(cell)?);
            }
            rows.push(scalars);
        }
        Ok(BrokerExecOutcome::Rows {
            rowcount: outcome.rowcount,
            columns: cols,
            rows,
        })
    } else {
        Ok(BrokerExecOutcome::Count {
            rowcount: outcome.rowcount,
            lastrowid: outcome.lastrowid.and_then(|id| u64::try_from(id).ok()),
        })
    }
}

struct Db2BrokerPool {
    core: Db2PoolCore,
    active_cancels: Arc<CancelRegistry>,
}

struct Db2BrokerDialect {
    stmt_cache: Option<Arc<ShmStatementCache>>,
    #[cfg(test)]
    last_cancels: Mutex<Option<Arc<CancelRegistry>>>,
}

impl Db2BrokerDialect {
    fn new(stmt_cache: Option<Arc<ShmStatementCache>>) -> Self {
        Self {
            stmt_cache,
            #[cfg(test)]
            last_cancels: Mutex::new(None),
        }
    }

    fn resolve_cached_qmark_count(&self, raw_sql: &str) -> usize {
        let dialect = DIALECT_TAG_DB2 as u8;
        if let Some(ref cache) = self.stmt_cache
            && let Some(entry) = cache.lookup(dialect, raw_sql.as_bytes())
        {
            return usize::from(entry.param_count);
        }
        let count = count_qmark_placeholders(raw_sql);
        if let Some(ref cache) = self.stmt_cache
            && let Ok(param_count_u16) = u16::try_from(count)
        {
            let _ = cache.insert(
                dialect,
                raw_sql.as_bytes(),
                param_count_u16,
                raw_sql.as_bytes(),
                &[],
            );
        }
        count
    }
}

impl BrokerDialect for Db2BrokerDialect {
    type Pool = Db2BrokerPool;
    type Conn = PooledDb2Connection;
    type CancelToken = ();
    type Error = Db2Error;

    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_DB2
    }

    fn dialect_name(&self) -> &'static str {
        "db2"
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::QuestionMark
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        let count = self.resolve_cached_qmark_count(sql);
        (sql.to_string(), count)
    }

    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<Arc<Self::Pool>, String> {
        if max_size == 0 {
            return Err("Db2 pool max_size must be >= 1".to_string());
        }
        let mut cfg = parse_db2_dsn(dsn).map_err(|e| e.to_string())?;
        cfg.pool_max_size = max_size;
        cfg.pool_min_size = cfg.pool_min_size.min(max_size);
        let settings = Db2PoolSettings::from_config(&cfg);
        let core = Db2PoolCore::new(cfg, settings).map_err(|e| e.to_string())?;
        let active_cancels = Arc::new(CancelRegistry::default());
        #[cfg(test)]
        {
            *lock_state(&self.last_cancels) = Some(Arc::clone(&active_cancels));
        }
        Ok(Arc::new(Db2BrokerPool {
            core,
            active_cancels,
        }))
    }

    fn begin_close_pool(&self, pool: &Arc<Self::Pool>) {
        let handles = pool.active_cancels.snapshot_all();
        if !handles.is_empty() {
            block_on_db(async move {
                for handle in handles {
                    let _ = handle.interrupt().await;
                }
            });
        }
    }

    fn close_pool(&self, pool: Arc<Self::Pool>) {
        let cancels = Arc::clone(&pool.active_cancels);
        block_on_db(async move {
            pool.core.close().await;
        });
        cancels.clear();
    }

    fn acquire_native(
        &self,
        pool: &Arc<Self::Pool>,
        _ctx: BrokerRequestContext,
    ) -> Result<Self::Conn, Self::Error> {
        let pool = Arc::clone(pool);
        block_on_db(async move { pool.core.acquire().await })
    }

    fn execute_pinned(
        &self,
        pool: &Arc<Self::Pool>,
        conn: &mut Self::Conn,
        op: BrokerPinnedOp<'_>,
        ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        let scope = CancelScope::for_request(ctx.lease_slot, ctx.lease_generation);
        let active_cancels = Arc::clone(&pool.active_cancels);
        match op {
            BrokerPinnedOp::Begin(_) => {
                block_on_db(async move {
                    let _cancel = active_cancels.register(scope, conn.cancel.clone());
                    let res = conn.begin(None).await;
                    if res.is_err() {
                        conn.mark_broken();
                    }
                    res
                })?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Execute { sql, params, .. } => {
                let bound: Vec<Db2Param> = params.iter().map(scalar_to_db2_param).collect();
                let outcome = block_on_db(async move {
                    let _cancel = active_cancels.register(scope, conn.cancel.clone());
                    Db2StatementRunner::run_statement_materializing_lobs(conn, sql, &bound, false)
                        .await
                })?;
                db2_outcome_to_broker(outcome)
            }
            BrokerPinnedOp::ExecuteMany { .. } => Err(Db2Error::not_supported(
                "EXECUTE_MANY is not supported in Db2 broker pool",
            )),
            BrokerPinnedOp::Commit => {
                block_on_db(async move {
                    let _cancel = active_cancels.register(scope, conn.cancel.clone());
                    let res = conn.commit().await;
                    if res.is_err() {
                        conn.mark_broken();
                    }
                    res
                })?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Rollback => {
                block_on_db(async move {
                    let _cancel = active_cancels.register(scope, conn.cancel.clone());
                    let res = conn.rollback().await;
                    if res.is_err() {
                        conn.mark_broken();
                    }
                    res
                })?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Savepoint(sp) => {
                block_on_db(async move {
                    let _cancel = active_cancels.register(scope, conn.cancel.clone());
                    conn.savepoint(sp).await
                })?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::ReleaseSavepoint(sp) => {
                block_on_db(async move {
                    let _cancel = active_cancels.register(scope, conn.cancel.clone());
                    conn.release_savepoint(sp).await
                })?;
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::RollbackToSavepoint(sp) => {
                block_on_db(async move {
                    let _cancel = active_cancels.register(scope, conn.cancel.clone());
                    conn.rollback_to_savepoint(sp).await
                })?;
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
                let bound: Vec<Db2Param> = params.iter().map(scalar_to_db2_param).collect();
                let scope = CancelScope::for_request(ctx.lease_slot, ctx.lease_generation);
                let active_cancels = Arc::clone(&pool.active_cancels);
                let pool = Arc::clone(pool);
                let outcome = block_on_db(async move {
                    let mut conn = pool.core.acquire().await?;
                    let cancel_guard = active_cancels.register(scope, conn.cancel.clone());
                    let res = Db2StatementRunner::run_statement_materializing_lobs(
                        &mut conn, sql, &bound, false,
                    )
                    .await;
                    drop(cancel_guard);
                    conn.return_to_pool().await;
                    res
                })?;
                db2_outcome_to_broker(outcome)
            }
            BrokerUnpinnedOp::ExecuteMany { .. } => Err(Db2Error::not_supported(
                "EXECUTE_MANY is not supported in Db2 broker pool",
            )),
        }
    }

    fn is_connection_broken(&self, conn: &Self::Conn, err: &Self::Error) -> bool {
        conn.broken || err.kind == Db2ErrorKind::ConnectionFailure
    }

    fn reset_connection(&self, _pool: &Arc<Self::Pool>, conn: Self::Conn) {
        block_on_db(conn.return_to_pool());
    }

    fn discard_connection(&self, _pool: &Arc<Self::Pool>, mut conn: Self::Conn) {
        conn.mark_broken();
        block_on_db(conn.return_to_pool());
    }

    fn cancel_request(
        &self,
        pool: &Arc<Self::Pool>,
        ctx: BrokerRequestContext,
    ) -> Result<(), Self::Error> {
        let scope = CancelScope::for_request(ctx.lease_slot, ctx.lease_generation);
        let handles = pool.active_cancels.snapshot(scope);
        if handles.is_empty() {
            return Ok(());
        }
        let err = block_on_db(async move {
            let mut first_err: Option<Db2Error> = None;
            for handle in handles {
                if let Err(err) = handle.interrupt().await
                    && first_err.is_none()
                {
                    first_err = Some(err);
                }
            }
            first_err
        });
        match err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    fn classify_error(&self, err: &Self::Error) -> (&'static str, Option<String>) {
        (db2_error_class(err.kind), err.sqlstate.clone())
    }
}

/// Shared-memory broker backend managing Db2 connection leases, statement plans, and
/// broker-hosted Db2 connection pools.
#[derive(Clone)]
pub struct Db2BrokerBackend {
    lease_table: Option<Arc<ShmLeaseTable>>,
    stmt_cache: Option<Arc<ShmStatementCache>>,
    engine: Arc<GenericBrokerEngine<Db2BrokerDialect>>,
}

impl Db2BrokerBackend {
    /// Initialize a new shared-memory [`Db2BrokerBackend`] with lease and statement cache slots.
    pub fn new(pool_size: u32, max_overflow: u32, stmt_capacity: u32) -> Result<Self, Db2Error> {
        let eff_pool = pool_size.max(1);
        let req_size =
            ShmLeaseTable::required_size_with_statements(eff_pool, max_overflow, stmt_capacity);
        let region = ShmRegion::create(req_size).map_err(|err| {
            Db2Error::config(format!("failed to allocate Db2 broker ShmRegion: {err}"))
        })?;
        let table = ShmLeaseTable::init_in_region_with_statements(
            region,
            eff_pool,
            max_overflow,
            stmt_capacity,
        )?;
        let cache = table.statement_cache().map(Arc::new);
        let engine = Arc::new(GenericBrokerEngine::new(Db2BrokerDialect::new(
            cache.clone(),
        )));
        Ok(Self {
            lease_table: Some(Arc::new(table)),
            stmt_cache: cache,
            engine,
        })
    }

    /// Construct a lightweight capsule backend without eagerly allocating a client `ShmLeaseTable`.
    #[must_use]
    pub fn new_capsule_backend() -> Self {
        let engine = Arc::new(GenericBrokerEngine::new(Db2BrokerDialect::new(None)));
        Self {
            lease_table: None,
            stmt_cache: None,
            engine,
        }
    }

    fn require_lease_table(&self) -> Result<&Arc<ShmLeaseTable>, Db2Error> {
        self.lease_table.as_ref().ok_or_else(|| {
            Db2Error::config("Db2BrokerBackend capsule instance has no client ShmLeaseTable")
        })
    }

    /// Acquire a connection lease tagged with [`DIALECT_TAG_DB2`].
    pub fn acquire_lease(
        &self,
        worker_pid: u32,
        ttl_ns: u64,
        timeout: Duration,
    ) -> Result<LeaseGrant, Db2Error> {
        self.require_lease_table()?
            .acquire(worker_pid, ttl_ns, timeout, u64::from(DIALECT_TAG_DB2))
            .map_err(Db2Error::from)
    }

    /// Release a previously acquired connection lease.
    pub fn release_lease(&self, grant: LeaseGrant) -> Result<(), Db2Error> {
        self.require_lease_table()?
            .release(grant.slot_index, grant.generation)
            .map_err(Db2Error::from)
    }

    /// Look up or compute the `?` placeholder count for `raw_sql`, caching under
    /// `DIALECT_TAG_DB2 as u8` when the SQL fits within the SHM statement cache entry limit.
    pub fn resolve_cached_qmark_count(&self, raw_sql: &str) -> usize {
        self.engine.dialect().resolve_cached_qmark_count(raw_sql)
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

    /// Return current statement cache telemetry counters, if enabled.
    pub fn statement_cache_stats(&self) -> Option<StatementCacheStats> {
        self.stmt_cache.as_ref().map(|c| c.stats())
    }

    /// Return the broker dialect tag (`DIALECT_TAG_DB2 = 15`).
    pub const fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_DB2
    }

    /// Return the broker dialect name (`"db2"`).
    pub const fn dialect(&self) -> &'static str {
        "db2"
    }
}

impl BrokerEngineBackend for Db2BrokerBackend {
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

impl BrokerPoolBackend for Db2BrokerBackend {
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
    use crate::errors::Db2ErrorKind;
    use vertebra_db::{DbRpcEncodedResponse, encode_dbrpc_response_frame};

    #[test]
    fn test_dialect_tag_db2_equals_15() {
        assert_eq!(DIALECT_TAG_DB2, 15);
        let capsule = Db2BrokerBackend::new_capsule_backend();
        assert_eq!(BrokerEngineBackend::dialect_tag(&capsule), 15);
        assert_eq!(BrokerEngineBackend::dialect_name(&capsule), "db2");
    }

    #[test]
    fn test_acquire_and_release_lease_updates_stats() {
        let broker = Db2BrokerBackend::new(2, 1, 16).expect("create broker");
        let grant = broker
            .acquire_lease(std::process::id(), 5_000_000_000, Duration::from_millis(50))
            .expect("acquire lease");
        assert_eq!(broker.lease_stats().active_leases, 1);
        assert_eq!(broker.lease_stats().total_acquired, 1);
        broker.release_lease(grant).expect("release lease");
        assert_eq!(broker.lease_stats().active_leases, 0);
        assert_eq!(broker.lease_stats().total_released, 1);

        let double_err = broker.release_lease(grant).expect_err("double release");
        assert_eq!(double_err.kind, Db2ErrorKind::Internal);
    }

    #[test]
    fn test_lease_exhaustion_times_out_cleanly() {
        let broker = Db2BrokerBackend::new(0, 0, 8).expect("pool_size 0 clamps to 1");
        assert_eq!(broker.lease_stats().pool_size, 1);
        let g1 = broker
            .acquire_lease(std::process::id(), 5_000_000_000, Duration::from_millis(20))
            .expect("first lease");
        let err = broker
            .acquire_lease(std::process::id(), 5_000_000_000, Duration::from_millis(25))
            .expect_err("exhausted");
        assert_eq!(err.kind, Db2ErrorKind::PoolExhausted);
        broker.release_lease(g1).expect("release");
    }

    #[test]
    fn test_capsule_backend_rejects_direct_lease() {
        let capsule = Db2BrokerBackend::new_capsule_backend();
        let err = capsule
            .acquire_lease(std::process::id(), 1_000_000_000, Duration::from_millis(10))
            .expect_err("capsule rejects direct lease");
        assert_eq!(err.kind, Db2ErrorKind::Interface);
        assert!(capsule.statement_cache_stats().is_none());

        let pool_id = capsule
            .open_pool("db2://u:p@127.0.0.1:50000/DB", 2)
            .expect("open pool");
        capsule.close_pool(pool_id);
        capsule.close_pool(pool_id);
    }

    #[test]
    fn test_statement_cache_skips_oversized_sql() {
        let broker = Db2BrokerBackend::new(1, 0, 16).expect("create broker");
        let sql = "SELECT id FROM users WHERE a = ? AND b = ?";
        assert_eq!(broker.resolve_cached_qmark_count(sql), 2);
        assert_eq!(broker.resolve_cached_qmark_count(sql), 2);
        let stats = broker.statement_cache_stats().expect("stats");
        assert_eq!(stats.inserts, 1);
        assert_eq!(stats.hits, 1);

        let oversized = format!(
            "SELECT {} FROM SYSIBM.SYSDUMMY1 WHERE x = ?",
            "a".repeat(2048)
        );
        assert_eq!(broker.resolve_cached_qmark_count(&oversized), 1);
        let stats_after = broker.statement_cache_stats().expect("stats");
        assert_eq!(stats_after.inserts, 1);
    }

    fn make_dbrpc_frame(
        op: vertebra_core::dbrpc::DbRpcOp,
        request_id: u64,
        sql: Option<&str>,
        savepoint: Option<&str>,
    ) -> Vec<u8> {
        vertebra_db::dbrpc_test_codec::encode_request_frame(op, request_id, 0, 1, sql, savepoint)
    }

    #[test]
    fn test_broker_cancel_idle_unsupported_closed_and_unknown_pool() {
        use crate::secrets::Db2StagedSecrets;
        use vertebra_core::dbrpc::DbRpcOp;

        let broker = Db2BrokerBackend::new_capsule_backend();
        let pool_id = broker
            .open_pool("db2://u:p@127.0.0.1:50000/DB", 2)
            .expect("open pool");

        let idle_resp = broker
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Cancel, 11, None, None))
            .expect("idle cancel");
        assert_eq!(
            idle_resp,
            encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_count(11, 0, None))
        );

        let cfg = parse_db2_dsn("db2://u:p@127.0.0.1:50000/DB").expect("parse");
        let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");
        let handle = Db2CancelHandle::unsupported(Duration::from_secs(1), secrets);
        let active_cancels = lock_state(&broker.engine.dialect().last_cancels)
            .clone()
            .expect("pool cancel registry");
        let scope = CancelScope::Pinned {
            slot: 0,
            generation: 1,
        };
        let guard = active_cancels.register(scope, handle.clone());

        let err_resp = broker
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Cancel, 12, None, None))
            .expect("unsupported cancel encodes Db2Error");
        let mut expected_resp = DbRpcEncodedResponse::error(
            12,
            "NotSupportedError",
            "Db2 server did not provide an RDB interrupt token; cancel is not supported",
        );
        expected_resp.sqlstate = Some("0A000".to_owned());
        let expected_err = encode_dbrpc_response_frame(&expected_resp);
        assert_eq!(err_resp, expected_err);

        handle.mark_closed();
        let closed_resp = broker
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Cancel, 13, None, None))
            .expect("closed cancel is no-op");
        assert_eq!(
            closed_resp,
            encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_count(13, 0, None))
        );

        drop(guard);
        assert!(active_cancels.snapshot(scope).is_empty());

        let _lingering = active_cancels.register(CancelScope::Unleased, handle);
        broker.close_pool(pool_id);
        assert!(active_cancels.snapshot_all().is_empty());
        let missing_err = broker
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Cancel, 14, None, None))
            .expect_err("unknown pool must err");
        assert!(missing_err.contains("unknown db2 broker pool id"));
    }

    #[test]
    fn test_db2_cell_to_scalar_maps_materialized_and_rejects_unmaterialized_lob() {
        use justybase_db2::network::{codepoint as cp, ddm, dss};
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        use crate::connection::Db2Connection;
        use crate::secrets::Db2StagedSecrets;

        assert_eq!(
            db2_cell_to_scalar(&Db2CellValue::Bytes(vec![1, 2, 3])).expect("bytes"),
            DbRpcScalar::Bytes(vec![1, 2, 3])
        );
        assert_eq!(
            db2_cell_to_scalar(&Db2CellValue::String("clob text".to_string())).expect("string"),
            DbRpcScalar::Str("clob text".to_string())
        );

        let lob_cell = block_on_db(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let port = listener.local_addr().expect("addr").port();

            let server = tokio::spawn(async move {
                async fn read_chain(socket: &mut tokio::net::TcpStream) -> Vec<dss::DssPacket> {
                    let mut out = Vec::new();
                    loop {
                        let Ok(pkt) = dss::read_dss(socket).await else {
                            return out;
                        };
                        let chained = pkt.header.chained;
                        out.push(pkt);
                        if !chained {
                            return out;
                        }
                    }
                }
                async fn send(
                    socket: &mut tokio::net::TcpStream,
                    codepoint: cp::CodePoint,
                    payload: &[u8],
                    chained: bool,
                ) {
                    let obj = ddm::pack_ddm_object(codepoint, payload);
                    let bytes = dss::encode_reply_dss(&obj, chained, 1);
                    let _ = socket.write_all(&bytes).await;
                }

                let (mut socket, _) = listener.accept().await.expect("accept");
                let _ = read_chain(&mut socket).await;
                send(
                    &mut socket,
                    cp::ACCSECRD,
                    &ddm::pack_u16(cp::SECMEC, 3),
                    false,
                )
                .await;
                let _ = read_chain(&mut socket).await;
                send(
                    &mut socket,
                    cp::SECCHKRM,
                    &ddm::pack_bytes(cp::SECCHKCD, &[0]),
                    true,
                )
                .await;
                send(&mut socket, cp::ACCRDBRM, &[], false).await;

                loop {
                    let chain = read_chain(&mut socket).await;
                    if chain.is_empty() {
                        return;
                    }
                    if chain.iter().any(|p| p.codepoint == cp::OPNQRY) {
                        break;
                    }
                    send(&mut socket, cp::SQLCARD, &[0u8; 54], false).await;
                }
                send(
                    &mut socket,
                    cp::QRYDSC,
                    &[6, 0x76, 0xd0, 0xc9, 0x80, 9],
                    true,
                )
                .await;
                send(
                    &mut socket,
                    cp::OPNQRYRM,
                    &ddm::pack_bytes(cp::QRYINSID, &1u64.to_be_bytes()),
                    false,
                )
                .await;

                let _ = read_chain(&mut socket).await;
                let mut row = vec![0xff, 0x00, 0x00, 0x03];
                row.extend_from_slice(&0u64.to_be_bytes());
                row.extend_from_slice(&0x1122_3344_5566_7788u64.to_be_bytes());
                send(&mut socket, cp::QRYDTA, &row, true).await;
                send(&mut socket, cp::ENDQRYRM, &[], false).await;
            });

            let cfg = Arc::new(
                parse_db2_dsn(&format!("db2://db2inst1:password@127.0.0.1:{port}/TESTDB"))
                    .expect("parse"),
            );
            let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");
            let mut conn = Db2Connection::open(cfg, secrets).await.expect("open");
            let outcome =
                Db2StatementRunner::run_statement(&mut conn, "SELECT b FROM t", &[], false)
                    .await
                    .expect("run_statement");
            let _ = conn.close().await;
            let _ = server.await;
            outcome
                .rows
                .into_iter()
                .next()
                .unwrap()
                .into_iter()
                .next()
                .unwrap()
        });

        assert!(matches!(lob_cell, Db2CellValue::Lob(_)));
        let err = db2_cell_to_scalar(&lob_cell).expect_err("unmaterialized LOB must fail");
        assert_eq!(err.kind, Db2ErrorKind::Data);
        assert!(err.message.contains("unmaterialized Db2 progressive LOB"));
    }
}
