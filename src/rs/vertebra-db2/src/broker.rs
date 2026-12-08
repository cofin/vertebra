//! Shared-memory connection lease broker and seqlock statement plan cache for `vertebra-db2`.
//!
//! Coordinates cross-worker connection slot leases (`ShmLeaseTable`), caches `?` placeholder
//! counts in `ShmStatementCache` under [`DIALECT_TAG_DB2`] (`15`), and exports the
//! `BrokerEngineBackend` / `BrokerPoolBackend` contract for `vertebra.BrokerEngineCapsule`.

use std::sync::Arc;
use std::time::Duration;

use vertebra_core::broker::{
    LeaseGrant, LeaseTableStats, ShmLeaseTable, ShmStatementCache, StatementCacheStats,
};
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_core::shm::ShmRegion;
use vertebra_db::py_async::block_on_db;
use vertebra_db::py_broker::BrokerPoolRegistry;
use vertebra_db::{
    BrokerEngineBackend, BrokerPoolBackend, DbRpcEncodedResponse, DbRpcScalar,
    decode_dbrpc_request_frame, encode_dbrpc_response_frame,
};

use crate::codecs::{Db2CellValue, Db2Param, count_qmark_placeholders};
use crate::config::parse_db2_dsn;
use crate::errors::Db2Error;
use crate::pool::{Db2PoolCore, Db2PoolSettings};
use crate::runner::Db2StatementRunner;

/// Canonical broker dialect tag for IBM Db2 LUW (`DB2_DIALECT_TAG = 15`).
pub const DIALECT_TAG_DB2: u16 = 15;

/// Shared-memory broker backend managing Db2 connection leases, statement plans, and
/// broker-hosted Db2 connection pools.
#[derive(Clone)]
pub struct Db2BrokerBackend {
    lease_table: Option<Arc<ShmLeaseTable>>,
    stmt_cache: Option<Arc<ShmStatementCache>>,
    pools: Arc<BrokerPoolRegistry<Db2PoolCore>>,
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
        Ok(Self {
            lease_table: Some(Arc::new(table)),
            stmt_cache: cache,
            pools: Arc::new(BrokerPoolRegistry::new()),
        })
    }

    /// Construct a lightweight capsule backend without eagerly allocating a client `ShmLeaseTable`.
    #[must_use]
    pub fn new_capsule_backend() -> Self {
        Self {
            lease_table: None,
            stmt_cache: None,
            pools: Arc::new(BrokerPoolRegistry::new()),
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

fn db2_cell_to_scalar(cell: &Db2CellValue) -> DbRpcScalar {
    match cell {
        Db2CellValue::Null => DbRpcScalar::Null,
        Db2CellValue::Bool(b) => DbRpcScalar::Bool(*b),
        Db2CellValue::Int64(v) => DbRpcScalar::Int(*v),
        Db2CellValue::Float64(v) => DbRpcScalar::Float(*v),
        Db2CellValue::Decimal(s) | Db2CellValue::String(s) => DbRpcScalar::Str(s.clone()),
        Db2CellValue::Bytes(b) => DbRpcScalar::Bytes(b.clone()),
        Db2CellValue::Date(d) => DbRpcScalar::Str(d.to_string()),
        Db2CellValue::Time(t) => DbRpcScalar::Str(t.to_string()),
        Db2CellValue::Timestamp(dt) => DbRpcScalar::Str(dt.to_string()),
        Db2CellValue::Lob(_) => DbRpcScalar::Null,
    }
}

fn encode_db2_err(request_id: u64, err: &Db2Error) -> Vec<u8> {
    encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
        request_id,
        "Db2Error",
        err.to_string(),
    ))
}

impl BrokerEngineBackend for Db2BrokerBackend {
    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_DB2
    }

    fn dialect_name(&self) -> &'static str {
        "db2"
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        let count = self.resolve_cached_qmark_count(sql);
        (sql.to_string(), count)
    }
}

impl BrokerPoolBackend for Db2BrokerBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        if max_size == 0 {
            return Err("Db2 pool max_size must be >= 1".to_string());
        }
        let mut cfg = parse_db2_dsn(dsn).map_err(|e| e.to_string())?;
        cfg.pool_max_size = max_size;
        cfg.pool_min_size = cfg.pool_min_size.min(max_size);
        let settings = Db2PoolSettings::from_config(&cfg);
        let pool = Arc::new(Db2PoolCore::new(cfg, settings).map_err(|e| e.to_string())?);
        Ok(self.pools.register(pool))
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        let pool = self
            .pools
            .get(pool_id)
            .ok_or_else(|| format!("unknown Db2 pool id {pool_id}"))?;

        let req = decode_dbrpc_request_frame(frame)?;
        let req_id = req.request_id;
        match req.op {
            DbRpcOp::Execute => {
                let raw_sql = req
                    .sql
                    .ok_or_else(|| "DBRPC Execute frame missing SQL".to_string())?;
                let params: Vec<Db2Param> = req.params.iter().map(scalar_to_db2_param).collect();
                let res = block_on_db(async move {
                    let mut conn = pool.acquire().await?;
                    let outcome =
                        Db2StatementRunner::run_statement(&mut conn, &raw_sql, &params, false)
                            .await;
                    conn.return_to_pool().await;
                    outcome
                });
                match res {
                    Ok(outcome) => {
                        if outcome.has_result_set {
                            let cols = outcome.columns.into_iter().map(|c| c.name).collect();
                            let rows = outcome
                                .rows
                                .iter()
                                .map(|r| r.iter().map(db2_cell_to_scalar).collect())
                                .collect();
                            Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_rows(
                                req_id,
                                outcome.rowcount,
                                cols,
                                rows,
                            )))
                        } else {
                            Ok(encode_dbrpc_response_frame(
                                &DbRpcEncodedResponse::ok_count(
                                    req_id,
                                    outcome.rowcount,
                                    outcome.lastrowid.and_then(|id| u64::try_from(id).ok()),
                                ),
                            ))
                        }
                    }
                    Err(err) => Ok(encode_db2_err(req_id, &err)),
                }
            }
            DbRpcOp::Begin => {
                let res = block_on_db(async move {
                    let mut conn = pool.acquire().await?;
                    let out = conn.begin(None).await;
                    conn.return_to_pool().await;
                    out
                });
                match res {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                    Err(err) => Ok(encode_db2_err(req_id, &err)),
                }
            }
            DbRpcOp::Commit => {
                let res = block_on_db(async move {
                    let mut conn = pool.acquire().await?;
                    let out = conn.commit().await;
                    conn.return_to_pool().await;
                    out
                });
                match res {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                    Err(err) => Ok(encode_db2_err(req_id, &err)),
                }
            }
            DbRpcOp::Rollback => {
                let savepoint = req.savepoint;
                let res = block_on_db(async move {
                    let mut conn = pool.acquire().await?;
                    let out = if let Some(sp) = savepoint {
                        conn.rollback_to_savepoint(&sp).await
                    } else {
                        conn.rollback().await
                    };
                    conn.return_to_pool().await;
                    out
                });
                match res {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                    Err(err) => Ok(encode_db2_err(req_id, &err)),
                }
            }
            DbRpcOp::Savepoint => {
                let sp = req
                    .savepoint
                    .ok_or_else(|| "DBRPC Savepoint frame missing savepoint name".to_string())?;
                let res = block_on_db(async move {
                    let mut conn = pool.acquire().await?;
                    let out = conn.savepoint(&sp).await;
                    conn.return_to_pool().await;
                    out
                });
                match res {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                    Err(err) => Ok(encode_db2_err(req_id, &err)),
                }
            }
            DbRpcOp::Cancel => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req_id, 0, None),
            )),
            DbRpcOp::Close => {
                self.close_pool(pool_id);
                Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                ))
            }
            other => Err(format!("unsupported DBRPC op {other:?} in Db2 broker pool")),
        }
    }

    fn close_pool(&self, pool_id: u64) {
        if let Some(pool) = self.pools.remove(pool_id) {
            block_on_db(async move { pool.close().await });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::Db2ErrorKind;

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
}
