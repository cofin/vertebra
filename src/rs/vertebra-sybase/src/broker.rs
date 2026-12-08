//! Shared-memory connection lease broker, statement plan cache, and `BrokerEngineBackend` /
//! `BrokerPoolBackend` implementation for `vertebra-sybase` (`DIALECT_TAG_SYBASE = 16`).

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

use crate::client::SybaseClient;
use crate::codecs::SybaseCellValue;
use crate::config::SybaseClientConfig;
use crate::errors::SybaseError;
use crate::params::{SybaseParam, rewrite_sybase_placeholders};

/// Canonical broker dialect tag for SAP ASE / Sybase (`16`), matching `SYBASE_DIALECT_TAG` in Python.
pub const DIALECT_TAG_SYBASE: u16 = 16;

/// Shared-memory broker backend managing Sybase connection leases, `?`-rewritten SQL plans, and
/// broker-hosted native client pools.
#[derive(Clone)]
pub struct SybaseBrokerBackend {
    lease_table: Option<Arc<ShmLeaseTable>>,
    stmt_cache: Option<Arc<ShmStatementCache>>,
    pools: Arc<BrokerPoolRegistry<SybaseClient>>,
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
        Ok(Self {
            lease_table: Some(Arc::new(table)),
            stmt_cache: cache,
            pools: Arc::new(BrokerPoolRegistry::new()),
        })
    }

    /// Construct a lightweight capsule backend that manages broker-hosted pools without allocating
    /// a client-side `ShmLeaseTable`.
    #[must_use]
    pub fn new_capsule_backend() -> Self {
        Self {
            lease_table: None,
            stmt_cache: None,
            pools: Arc::new(BrokerPoolRegistry::new()),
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

fn encode_sybase_err(request_id: u64, err: &SybaseError) -> Vec<u8> {
    encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
        request_id,
        "SybaseError",
        err.to_string(),
    ))
}

impl BrokerEngineBackend for SybaseBrokerBackend {
    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_SYBASE
    }

    fn dialect_name(&self) -> &'static str {
        "sybase"
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        self.resolve_or_rewrite_sql(sql)
    }
}

impl BrokerPoolBackend for SybaseBrokerBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        if max_size == 0 {
            return Err("Sybase pool max_size must be >= 1".to_string());
        }
        let cfg = SybaseClientConfig::from_dsn(dsn).map_err(|e| e.to_string())?;
        let client = Arc::new(SybaseClient::new(cfg).map_err(|e| e.to_string())?);
        Ok(self.pools.register(client))
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        let client = self
            .pools
            .get(pool_id)
            .ok_or_else(|| format!("unknown pool id {pool_id}"))?;

        let req = decode_dbrpc_request_frame(frame)?;
        let req_id = req.request_id;
        match req.op {
            DbRpcOp::Execute => {
                let raw_sql = req
                    .sql
                    .ok_or_else(|| "DBRPC Execute frame missing SQL".to_string())?;
                let (rewritten, _) = self.resolve_or_rewrite_sql(&raw_sql);
                let params: Vec<SybaseParam> =
                    req.params.iter().map(scalar_to_sybase_param).collect();
                match block_on_db(
                    async move { client.execute_statement(&rewritten, &params).await },
                ) {
                    Ok(res) => {
                        if res.columns.is_empty() {
                            Ok(encode_dbrpc_response_frame(
                                &DbRpcEncodedResponse::ok_count(
                                    req_id,
                                    res.rows_affected.max(0),
                                    None,
                                ),
                            ))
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
                            Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_rows(
                                req_id,
                                res.rows_affected.max(0),
                                cols,
                                rows,
                            )))
                        }
                    }
                    Err(err) => Ok(encode_sybase_err(req_id, &err)),
                }
            }
            DbRpcOp::Begin => match block_on_db(async move { client.begin(None).await }) {
                Ok(()) => Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                )),
                Err(err) => Ok(encode_sybase_err(req_id, &err)),
            },
            DbRpcOp::Commit => match block_on_db(async move { client.commit().await }) {
                Ok(()) => Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                )),
                Err(err) => Ok(encode_sybase_err(req_id, &err)),
            },
            DbRpcOp::Rollback => {
                let res = if let Some(sp) = req.savepoint {
                    block_on_db(async move { client.rollback_to_savepoint(&sp).await })
                } else {
                    block_on_db(async move { client.rollback().await })
                };
                match res {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                    Err(err) => Ok(encode_sybase_err(req_id, &err)),
                }
            }
            DbRpcOp::Savepoint => {
                let sp = req
                    .savepoint
                    .ok_or_else(|| "DBRPC Savepoint frame missing savepoint name".to_string())?;
                match block_on_db(async move { client.savepoint(&sp).await }) {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                    Err(err) => Ok(encode_sybase_err(req_id, &err)),
                }
            }
            DbRpcOp::Cancel => {
                client.cancel();
                Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                ))
            }
            DbRpcOp::Close => {
                self.close_pool(pool_id);
                Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                ))
            }
            other => Err(format!(
                "unsupported DBRPC op {other:?} in Sybase broker pool"
            )),
        }
    }

    fn close_pool(&self, pool_id: u64) {
        if let Some(client) = self.pools.remove(pool_id) {
            let _ = block_on_db(async move { client.close().await });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::SybaseErrorKind;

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
}
