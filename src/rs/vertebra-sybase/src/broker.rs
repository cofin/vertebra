//! Shared-memory connection lease broker, statement plan cache, and `BrokerEngineBackend` /
//! `BrokerPoolBackend` implementation for `vertebra-sybase` (`DIALECT_TAG_SYBASE = 16`).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use vertebra_core::broker::{
    LeaseGrant, LeaseTableStats, ShmLeaseTable, ShmStatementCache, StatementCacheStats,
};
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_core::shm::ShmRegion;
use vertebra_db::py_async::block_on_db;
use vertebra_db::py_broker::BrokerPoolRegistry;
use vertebra_db::py_cursor::lock_state;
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

/// Bounded multi-connection client pool managed by [`SybaseBrokerBackend`].
pub struct SybaseBrokerPool {
    config: SybaseClientConfig,
    max_size: usize,
    idle: Mutex<VecDeque<Arc<SybaseClient>>>,
    semaphore: Arc<Semaphore>,
    active: Mutex<Vec<Arc<SybaseClient>>>,
    closed: AtomicBool,
}

struct PooledSybaseClient {
    pool: Arc<SybaseBrokerPool>,
    client: Option<Arc<SybaseClient>>,
    _permit: OwnedSemaphorePermit,
}

impl PooledSybaseClient {
    fn client(&self) -> &SybaseClient {
        self.client.as_ref().expect("pooled client active")
    }

    async fn release(mut self) {
        if let Some(client) = self.client.take() {
            let should_close = self.pool.release_client(&client);
            if should_close && !client.is_closed() {
                let _ = client.close().await;
            }
        }
    }
}

impl Drop for PooledSybaseClient {
    fn drop(&mut self) {
        if let Some(client) = self.client.take() {
            let _ = self.pool.release_client(&client);
        }
    }
}

impl SybaseBrokerPool {
    /// Construct a bounded pool holding up to `max_size` concurrent [`SybaseClient`] instances.
    pub fn new(config: SybaseClientConfig, max_size: usize) -> Result<Self, SybaseError> {
        if max_size == 0 {
            return Err(SybaseError::config("Sybase pool max_size must be >= 1"));
        }
        config.validate()?;
        Ok(Self {
            config,
            max_size,
            idle: Mutex::new(VecDeque::with_capacity(max_size)),
            semaphore: Arc::new(Semaphore::new(max_size)),
            active: Mutex::new(Vec::with_capacity(max_size)),
            closed: AtomicBool::new(false),
        })
    }

    /// Return the configured upper bound on concurrent clients in this pool.
    #[must_use]
    pub const fn max_size(&self) -> usize {
        self.max_size
    }

    async fn checkout(self: &Arc<Self>) -> Result<PooledSybaseClient, SybaseError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(SybaseError::config("Sybase broker pool is closed"));
        }
        let permit = Arc::clone(&self.semaphore)
            .acquire_owned()
            .await
            .map_err(|_| SybaseError::config("Sybase broker pool is closed"))?;
        let reused = {
            let mut idle = lock_state(&self.idle);
            let mut found = None;
            while let Some(candidate) = idle.pop_front() {
                if !candidate.is_closed() {
                    found = Some(candidate);
                    break;
                }
            }
            found
        };
        let client = match reused {
            Some(c) => c,
            None => Arc::new(SybaseClient::new(self.config.clone())?),
        };
        {
            let mut active = lock_state(&self.active);
            if self.closed.load(Ordering::Acquire) {
                return Err(SybaseError::config("Sybase broker pool is closed"));
            }
            active.push(Arc::clone(&client));
        }
        Ok(PooledSybaseClient {
            pool: Arc::clone(self),
            client: Some(client),
            _permit: permit,
        })
    }

    fn release_client(&self, client: &Arc<SybaseClient>) -> bool {
        {
            let mut active = lock_state(&self.active);
            if let Some(pos) = active.iter().position(|c| Arc::ptr_eq(c, client)) {
                active.swap_remove(pos);
            }
        }
        if self.closed.load(Ordering::Acquire) || client.is_closed() {
            return true;
        }
        let mut idle = lock_state(&self.idle);
        if self.closed.load(Ordering::Acquire) || idle.len() >= self.max_size {
            return true;
        }
        idle.push_back(Arc::clone(client));
        false
    }

    fn cancel_active(&self) {
        let clients: Vec<Arc<SybaseClient>> = {
            let active = lock_state(&self.active);
            active.iter().map(Arc::clone).collect()
        };
        for client in clients {
            client.cancel();
        }
    }

    async fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.semaphore.close();
        let active_clients = {
            let mut active = lock_state(&self.active);
            std::mem::take(&mut *active)
        };
        let idle_clients = {
            let mut idle = lock_state(&self.idle);
            idle.drain(..).collect::<Vec<_>>()
        };
        for client in &active_clients {
            client.cancel();
        }
        for client in active_clients.into_iter().chain(idle_clients) {
            let _ = client.close().await;
        }
    }
}

/// Shared-memory broker backend managing Sybase connection leases, `?`-rewritten SQL plans, and
/// broker-hosted native client pools.
#[derive(Clone)]
pub struct SybaseBrokerBackend {
    lease_table: Option<Arc<ShmLeaseTable>>,
    stmt_cache: Option<Arc<ShmStatementCache>>,
    pools: Arc<BrokerPoolRegistry<SybaseBrokerPool>>,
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

enum BrokerControlOp {
    Begin,
    Commit,
    Rollback,
    RollbackToSavepoint(String),
    Savepoint(String),
}

async fn run_broker_control_op(
    pool: Arc<SybaseBrokerPool>,
    op: BrokerControlOp,
) -> Result<(), SybaseError> {
    let lease = pool.checkout().await?;
    let res = match op {
        BrokerControlOp::Begin => lease.client().begin(None).await,
        BrokerControlOp::Commit => lease.client().commit().await,
        BrokerControlOp::Rollback => lease.client().rollback().await,
        BrokerControlOp::RollbackToSavepoint(sp) => lease.client().rollback_to_savepoint(&sp).await,
        BrokerControlOp::Savepoint(sp) => lease.client().savepoint(&sp).await,
    };
    lease.release().await;
    res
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
        let max_size_usize = usize::try_from(max_size).map_err(|e| e.to_string())?;
        let pool = Arc::new(SybaseBrokerPool::new(cfg, max_size_usize).map_err(|e| e.to_string())?);
        Ok(self.pools.register(pool))
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        let pool = self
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
                match block_on_db(async move {
                    let lease = pool.checkout().await?;
                    let res = lease.client().execute_statement(&rewritten, &params).await;
                    lease.release().await;
                    res
                }) {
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
            DbRpcOp::Begin | DbRpcOp::Commit | DbRpcOp::Rollback | DbRpcOp::Savepoint => {
                let op = match req.op {
                    DbRpcOp::Begin => BrokerControlOp::Begin,
                    DbRpcOp::Commit => BrokerControlOp::Commit,
                    DbRpcOp::Rollback => match req.savepoint {
                        Some(sp) => BrokerControlOp::RollbackToSavepoint(sp),
                        None => BrokerControlOp::Rollback,
                    },
                    DbRpcOp::Savepoint => {
                        let sp = req.savepoint.ok_or_else(|| {
                            "DBRPC Savepoint frame missing savepoint name".to_string()
                        })?;
                        BrokerControlOp::Savepoint(sp)
                    }
                    _ => unreachable!(),
                };
                match block_on_db(run_broker_control_op(pool, op)) {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                    Err(err) => Ok(encode_sybase_err(req_id, &err)),
                }
            }
            DbRpcOp::Cancel => {
                pool.cancel_active();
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
        if let Some(pool) = self.pools.remove(pool_id) {
            block_on_db(async move { pool.close().await });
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

    fn mp_write_u64(buf: &mut Vec<u8>, v: u64) {
        if v <= 0x7f {
            buf.push(v as u8);
        } else if v <= u64::from(u8::MAX) {
            buf.push(0xcc);
            buf.push(v as u8);
        } else if v <= u64::from(u16::MAX) {
            buf.push(0xcd);
            buf.extend_from_slice(&(v as u16).to_be_bytes());
        } else if v <= u64::from(u32::MAX) {
            buf.push(0xce);
            buf.extend_from_slice(&(v as u32).to_be_bytes());
        } else {
            buf.push(0xcf);
            buf.extend_from_slice(&v.to_be_bytes());
        }
    }

    fn mp_write_opt_str(buf: &mut Vec<u8>, val: Option<&str>) {
        match val {
            None => buf.push(0xc0),
            Some(s) => {
                let b = s.as_bytes();
                if b.len() <= 31 {
                    buf.push(0xa0 | (b.len() as u8));
                } else if b.len() <= usize::from(u8::MAX) {
                    buf.push(0xd9);
                    buf.push(b.len() as u8);
                } else {
                    buf.push(0xda);
                    buf.extend_from_slice(&(b.len() as u16).to_be_bytes());
                }
                buf.extend_from_slice(b);
            }
        }
    }

    fn encode_dbrpc_req(op: DbRpcOp, request_id: u64, sql: Option<&str>) -> Vec<u8> {
        use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader};

        let mut out = DbRpcHeader::new(op, request_id, 0, 0).encode().to_vec();
        out.push(0x99);
        mp_write_u64(&mut out, u64::from(DBRPC_VERSION));
        mp_write_u64(&mut out, u64::from(op as u8));
        mp_write_u64(&mut out, request_id);
        mp_write_u64(&mut out, 0);
        mp_write_u64(&mut out, 0);
        mp_write_opt_str(&mut out, sql);
        out.push(0x90);
        mp_write_opt_str(&mut out, None);
        mp_write_u64(&mut out, 0);
        out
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
        assert!(String::from_utf8_lossy(&c1).contains("SybaseError"));
        assert!(String::from_utf8_lossy(&c2).contains("SybaseError"));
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

        let after_close = backend
            .execute(
                pool_id,
                &encode_dbrpc_req(DbRpcOp::Execute, 7, Some("SELECT 1")),
            )
            .unwrap_err();
        assert!(after_close.contains("unknown pool id"));

        server.abort();
    }
}
