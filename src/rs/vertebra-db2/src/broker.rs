//! Shared-memory connection lease broker and seqlock statement plan cache for `vertebra-db2`.
//!
//! Coordinates cross-worker connection slot leases (`ShmLeaseTable`), caches `?` placeholder
//! counts in `ShmStatementCache` under [`DIALECT_TAG_DB2`] (`15`), and exports the
//! `BrokerEngineBackend` / `BrokerPoolBackend` contract for `vertebra.BrokerEngineCapsule`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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

use crate::codecs::{Db2CellValue, Db2Param, count_qmark_placeholders};
use crate::config::parse_db2_dsn;
use crate::connection::validate_identifier;
use crate::errors::Db2Error;
use crate::pool::{Db2PoolCore, Db2PoolSettings, PooledDb2Connection};
use crate::runner::Db2StatementRunner;
use crate::transport::Db2CancelHandle;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum CancelScope {
    Unleased {
        pool_id: u64,
    },
    Pinned {
        pool_id: u64,
        slot: u32,
        generation: u64,
    },
}

impl CancelScope {
    fn for_request(pool_id: u64, slot: u32, generation: u64) -> Self {
        if generation > 0 {
            Self::Pinned {
                pool_id,
                slot,
                generation,
            }
        } else {
            Self::Unleased { pool_id }
        }
    }

    fn pool_id(self) -> u64 {
        match self {
            Self::Unleased { pool_id } | Self::Pinned { pool_id, .. } => pool_id,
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

    fn clear_pool(&self, pool_id: u64) {
        let mut guard = lock_state(&self.by_scope);
        guard.retain(|scope, _| scope.pool_id() != pool_id);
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

type PinnedDb2Conn = Arc<tokio::sync::Mutex<Option<(u64, PooledDb2Connection)>>>;

#[derive(Clone, Copy)]
struct LeaseTarget {
    pool_id: u64,
    slot: u32,
    generation: u64,
}

enum PinnedOpControl {
    Keep,
    Take,
}

enum PinnedControlOp {
    Commit,
    Rollback,
    Savepoint(String),
    RollbackToSavepoint(String),
}

struct PinnedActionSpec {
    op_name: &'static str,
    allow_missing_or_unleased: bool,
    control: PinnedOpControl,
    op: PinnedControlOp,
}

#[derive(Default)]
struct PinnedSlotState {
    high_water_gen: u64,
    begin_seq: u64,
    entry: Option<PinnedDb2Conn>,
}

enum PinnedActionLookup {
    Missing {
        allow: bool,
    },
    Active {
        pinned_conn: Option<PinnedDb2Conn>,
        evicted: Option<PinnedDb2Conn>,
        newer_evicted: bool,
    },
    Stale,
}

/// Canonical broker dialect tag for IBM Db2 LUW (`DB2_DIALECT_TAG = 15`).
pub const DIALECT_TAG_DB2: u16 = 15;

/// Shared-memory broker backend managing Db2 connection leases, statement plans, and
/// broker-hosted Db2 connection pools.
#[derive(Clone)]
pub struct Db2BrokerBackend {
    lease_table: Option<Arc<ShmLeaseTable>>,
    stmt_cache: Option<Arc<ShmStatementCache>>,
    pools: Arc<BrokerPoolRegistry<Db2PoolCore>>,
    active_cancels: Arc<CancelRegistry>,
    pinned: Arc<Mutex<HashMap<(u64, u32), PinnedSlotState>>>,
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
            active_cancels: Arc::new(CancelRegistry::default()),
            pinned: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Construct a lightweight capsule backend without eagerly allocating a client `ShmLeaseTable`.
    #[must_use]
    pub fn new_capsule_backend() -> Self {
        Self {
            lease_table: None,
            stmt_cache: None,
            pools: Arc::new(BrokerPoolRegistry::new()),
            active_cancels: Arc::new(CancelRegistry::default()),
            pinned: Arc::new(Mutex::new(HashMap::new())),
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

    fn stale_generation_err() -> Db2Error {
        Db2Error::config("stale lease generation for active pinned transaction")
    }

    fn encode_stale_generation_err(req_id: u64) -> Vec<u8> {
        encode_db2_err(req_id, &Self::stale_generation_err())
    }

    fn has_pool(&self, pool_id: u64) -> bool {
        self.pools.get(pool_id).is_some()
    }

    fn begin_pinned_slot(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<(u64, Option<PinnedDb2Conn>), ()> {
        let mut guard = lock_state(&self.pinned);
        let state = guard.entry((pool_id, lease_slot)).or_default();
        if lease_generation < state.high_water_gen {
            return Err(());
        }
        state.high_water_gen = lease_generation;
        state.begin_seq = state.begin_seq.wrapping_add(1);
        Ok((state.begin_seq, state.entry.take()))
    }

    fn inspect_pinned_for_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<Option<(u64, PinnedDb2Conn)>, ()> {
        let mut guard = lock_state(&self.pinned);
        let Some(state) = guard.get_mut(&(pool_id, lease_slot)) else {
            return Ok(None);
        };
        if lease_generation < state.high_water_gen {
            return Err(());
        }
        if let Some(entry) = state.entry.as_ref() {
            return Ok(Some((state.begin_seq, Arc::clone(entry))));
        }
        if lease_generation > state.high_water_gen {
            state.high_water_gen = lease_generation;
            state.begin_seq = state.begin_seq.wrapping_add(1);
        }
        Ok(None)
    }

    fn clear_stale_pinned_after_eviction(
        &self,
        pool_id: u64,
        lease_slot: u32,
        new_gen: u64,
        target: &PinnedDb2Conn,
    ) {
        let mut guard = lock_state(&self.pinned);
        if let Some(state) = guard.get_mut(&(pool_id, lease_slot)) {
            state.high_water_gen = state.high_water_gen.max(new_gen);
            state.begin_seq = state.begin_seq.wrapping_add(1);
            if state
                .entry
                .as_ref()
                .is_some_and(|existing| Arc::ptr_eq(existing, target))
            {
                state.entry = None;
            }
        }
    }

    fn error_on_drained_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Db2Error {
        let guard = lock_state(&self.pinned);
        if guard
            .get(&(pool_id, lease_slot))
            .is_some_and(|state| lease_generation < state.high_water_gen)
        {
            Self::stale_generation_err()
        } else {
            Db2Error::config("pinned transaction was closed or superseded")
        }
    }

    fn take_pinned_if_same(
        &self,
        pool_id: u64,
        lease_slot: u32,
        target: &PinnedDb2Conn,
    ) -> Option<PinnedDb2Conn> {
        let mut guard = lock_state(&self.pinned);
        let state = guard.get_mut(&(pool_id, lease_slot))?;
        if state
            .entry
            .as_ref()
            .is_some_and(|existing| Arc::ptr_eq(existing, target))
        {
            state.entry.take()
        } else {
            None
        }
    }

    fn install_pinned_entry(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
        begin_seq: u64,
        entry: PinnedDb2Conn,
    ) -> Result<Option<PinnedDb2Conn>, ()> {
        let mut guard = lock_state(&self.pinned);
        let Some(state) = guard.get_mut(&(pool_id, lease_slot)) else {
            return Err(());
        };
        if state.high_water_gen > lease_generation || state.begin_seq != begin_seq {
            return Err(());
        }
        Ok(state.entry.replace(entry))
    }

    fn drain_pool_pinned(&self, pool_id: u64) -> Vec<PinnedDb2Conn> {
        let mut guard = lock_state(&self.pinned);
        let keys: Vec<(u64, u32)> = guard
            .keys()
            .copied()
            .filter(|(pid, _)| *pid == pool_id)
            .collect();
        keys.into_iter()
            .filter_map(|k| guard.remove(&k).and_then(|state| state.entry))
            .collect()
    }

    fn check_cancel_lease_generation(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<(), ()> {
        let guard = lock_state(&self.pinned);
        if let Some(state) = guard.get(&(pool_id, lease_slot))
            && lease_generation < state.high_water_gen
        {
            return Err(());
        }
        Ok(())
    }

    async fn rollback_and_return(
        active_cancels: &Arc<CancelRegistry>,
        pool_id: u64,
        mut conn: PooledDb2Connection,
    ) -> Result<(), Db2Error> {
        let cancel_guard =
            active_cancels.register(CancelScope::Unleased { pool_id }, conn.cancel.clone());
        let rb_res = conn.rollback().await;
        drop(cancel_guard);
        if rb_res.is_err() {
            conn.mark_broken();
        }
        conn.return_to_pool().await;
        rb_res
    }

    async fn release_pinned_entry(
        active_cancels: &Arc<CancelRegistry>,
        pool_id: u64,
        entry: Option<PinnedDb2Conn>,
    ) -> Result<(), Db2Error> {
        if let Some(pinned_conn) = entry {
            let mut guard = pinned_conn.lock().await;
            if let Some((_, conn)) = guard.take() {
                drop(guard);
                return Self::rollback_and_return(active_cancels, pool_id, conn).await;
            }
        }
        Ok(())
    }

    fn lookup_pinned_action(
        &self,
        target: &LeaseTarget,
        allow_missing_or_unleased: bool,
        control: &PinnedOpControl,
    ) -> PinnedActionLookup {
        let mut guard = lock_state(&self.pinned);
        let Some(state) = guard.get_mut(&(target.pool_id, target.slot)) else {
            if allow_missing_or_unleased && target.generation > 0 {
                guard.insert(
                    (target.pool_id, target.slot),
                    PinnedSlotState {
                        high_water_gen: target.generation,
                        begin_seq: 1,
                        entry: None,
                    },
                );
            }
            return PinnedActionLookup::Missing {
                allow: allow_missing_or_unleased,
            };
        };
        if state.high_water_gen > 0 && target.generation == 0 && allow_missing_or_unleased {
            return PinnedActionLookup::Missing { allow: true };
        }
        if target.generation < state.high_water_gen {
            return PinnedActionLookup::Stale;
        }
        if state.entry.is_none() {
            if allow_missing_or_unleased {
                if target.generation >= state.high_water_gen && target.generation > 0 {
                    state.high_water_gen = target.generation;
                    state.begin_seq = state.begin_seq.wrapping_add(1);
                }
                return PinnedActionLookup::Missing { allow: true };
            }
            return PinnedActionLookup::Missing { allow: false };
        }
        if target.generation > state.high_water_gen && state.high_water_gen > 0 {
            state.high_water_gen = target.generation;
            state.begin_seq = state.begin_seq.wrapping_add(1);
            let evicted = state.entry.take();
            return PinnedActionLookup::Active {
                pinned_conn: None,
                evicted,
                newer_evicted: true,
            };
        }
        let pinned_conn = match control {
            PinnedOpControl::Keep => state.entry.as_ref().map(Arc::clone),
            PinnedOpControl::Take => state.entry.take(),
        };
        PinnedActionLookup::Active {
            pinned_conn,
            evicted: None,
            newer_evicted: false,
        }
    }

    async fn run_pinned_action(
        &self,
        target: LeaseTarget,
        spec: PinnedActionSpec,
    ) -> Result<(), Db2Error> {
        let PinnedActionSpec {
            op_name,
            allow_missing_or_unleased,
            control,
            op,
        } = spec;
        let lookup = self.lookup_pinned_action(&target, allow_missing_or_unleased, &control);
        match lookup {
            PinnedActionLookup::Missing { allow: true } => Ok(()),
            PinnedActionLookup::Missing { allow: false } => Err(Db2Error::config(format!(
                "cannot {op_name}: no transaction is in progress"
            ))),
            PinnedActionLookup::Stale => Err(Self::stale_generation_err()),
            PinnedActionLookup::Active {
                evicted: Some(evicted),
                newer_evicted: true,
                ..
            } => {
                Self::release_pinned_entry(&self.active_cancels, target.pool_id, Some(evicted))
                    .await?;
                if allow_missing_or_unleased {
                    Ok(())
                } else {
                    Err(Db2Error::config(format!(
                        "cannot {op_name}: no transaction is in progress for lease generation"
                    )))
                }
            }
            PinnedActionLookup::Active {
                pinned_conn: None, ..
            } => {
                if allow_missing_or_unleased {
                    Ok(())
                } else {
                    Err(Db2Error::config(format!(
                        "cannot {op_name}: no transaction is in progress"
                    )))
                }
            }
            PinnedActionLookup::Active {
                pinned_conn: Some(pinned_conn),
                ..
            } => {
                let mut guard = pinned_conn.lock().await;
                let Some(pinned_gen) = guard.as_ref().map(|(g, _)| *g) else {
                    return if allow_missing_or_unleased {
                        Ok(())
                    } else {
                        Err(Db2Error::config(format!(
                            "cannot {op_name}: no transaction is in progress"
                        )))
                    };
                };
                if target.generation < pinned_gen {
                    return Err(Self::stale_generation_err());
                }
                let cancel_scope = CancelScope::Pinned {
                    pool_id: target.pool_id,
                    slot: target.slot,
                    generation: pinned_gen,
                };
                match control {
                    PinnedOpControl::Keep => {
                        if let Some((_, conn)) = guard.as_mut() {
                            Self::apply_pinned_control_op(
                                &self.active_cancels,
                                cancel_scope,
                                conn,
                                &op,
                            )
                            .await?;
                        }
                        Ok(())
                    }
                    PinnedOpControl::Take => {
                        if let Some((_, mut conn)) = guard.take() {
                            drop(guard);
                            let out = Self::apply_pinned_control_op(
                                &self.active_cancels,
                                cancel_scope,
                                &mut conn,
                                &op,
                            )
                            .await;
                            if out.is_err() {
                                conn.mark_broken();
                            }
                            conn.return_to_pool().await;
                            out
                        } else {
                            Ok(())
                        }
                    }
                }
            }
        }
    }

    async fn apply_pinned_control_op(
        active_cancels: &Arc<CancelRegistry>,
        scope: CancelScope,
        conn: &mut PooledDb2Connection,
        op: &PinnedControlOp,
    ) -> Result<(), Db2Error> {
        let cancel_guard = active_cancels.register(scope, conn.cancel.clone());
        let res = match op {
            PinnedControlOp::Commit => conn.commit().await,
            PinnedControlOp::Rollback => conn.rollback().await,
            PinnedControlOp::Savepoint(sp) => conn.savepoint(sp).await,
            PinnedControlOp::RollbackToSavepoint(sp) => conn.rollback_to_savepoint(sp).await,
        };
        drop(cancel_guard);
        res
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
                let pinned = if req.lease_generation > 0 {
                    match self.inspect_pinned_for_execute(
                        pool_id,
                        req.lease_slot,
                        req.lease_generation,
                    ) {
                        Ok(found) => found,
                        Err(()) => {
                            return Ok(Self::encode_stale_generation_err(req_id));
                        }
                    }
                } else {
                    None
                };
                let active_cancels = Arc::clone(&self.active_cancels);
                let exec_scope =
                    CancelScope::for_request(pool_id, req.lease_slot, req.lease_generation);
                let res = block_on_db(async move {
                    if let Some((_, pinned_conn)) = pinned {
                        let mut stale_to_evict: Option<PooledDb2Connection> = None;
                        {
                            let mut guard = pinned_conn.lock().await;
                            if let Some((pinned_gen, conn)) = guard.as_mut() {
                                if *pinned_gen == req.lease_generation {
                                    let cancel_guard =
                                        active_cancels.register(exec_scope, conn.cancel.clone());
                                    let outcome =
                                        Db2StatementRunner::run_statement_materializing_lobs(
                                            conn, &raw_sql, &params, false,
                                        )
                                        .await;
                                    drop(cancel_guard);
                                    return outcome;
                                }
                                if req.lease_generation > *pinned_gen && *pinned_gen > 0 {
                                    if let Some((_, c)) = guard.take() {
                                        stale_to_evict = Some(c);
                                    }
                                } else {
                                    return Err(Self::stale_generation_err());
                                }
                            } else {
                                drop(guard);
                                return Err(self.error_on_drained_execute(
                                    pool_id,
                                    req.lease_slot,
                                    req.lease_generation,
                                ));
                            }
                        }
                        if let Some(stale) = stale_to_evict {
                            self.clear_stale_pinned_after_eviction(
                                pool_id,
                                req.lease_slot,
                                req.lease_generation,
                                &pinned_conn,
                            );
                            let _ =
                                Self::rollback_and_return(&active_cancels, pool_id, stale).await;
                        }
                    }
                    let mut conn = pool.acquire().await?;
                    let cancel_guard = active_cancels.register(exec_scope, conn.cancel.clone());
                    let outcome = Db2StatementRunner::run_statement_materializing_lobs(
                        &mut conn, &raw_sql, &params, false,
                    )
                    .await;
                    drop(cancel_guard);
                    conn.return_to_pool().await;
                    outcome
                });
                match res {
                    Ok(outcome) => {
                        if outcome.has_result_set {
                            let cols = outcome.columns.into_iter().map(|c| c.name).collect();
                            let mut rows = Vec::with_capacity(outcome.rows.len());
                            for row in &outcome.rows {
                                let mut scalars = Vec::with_capacity(row.len());
                                for cell in row {
                                    match db2_cell_to_scalar(cell) {
                                        Ok(scalar) => scalars.push(scalar),
                                        Err(err) => return Ok(encode_db2_err(req_id, &err)),
                                    }
                                }
                                rows.push(scalars);
                            }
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
                if req.lease_generation == 0 {
                    return Err("DBRPC Begin frame requires non-zero lease_generation".to_string());
                }
                let (begin_seq, previous) =
                    match self.begin_pinned_slot(pool_id, req.lease_slot, req.lease_generation) {
                        Ok(res) => res,
                        Err(()) => return Ok(Self::encode_stale_generation_err(req_id)),
                    };
                let active_cancels = Arc::clone(&self.active_cancels);
                let begin_scope = CancelScope::Pinned {
                    pool_id,
                    slot: req.lease_slot,
                    generation: req.lease_generation,
                };
                let outcome: Result<PooledDb2Connection, Db2Error> = block_on_db(async move {
                    let _ = Self::release_pinned_entry(&active_cancels, pool_id, previous).await;
                    let mut conn = pool.acquire().await?;
                    let cancel_guard = active_cancels.register(begin_scope, conn.cancel.clone());
                    let begin_res = conn.begin(None).await;
                    drop(cancel_guard);
                    if let Err(err) = begin_res {
                        conn.mark_broken();
                        conn.return_to_pool().await;
                        return Err(err);
                    }
                    Ok(conn)
                });
                match outcome {
                    Ok(conn) => {
                        let entry =
                            Arc::new(tokio::sync::Mutex::new(Some((req.lease_generation, conn))));
                        let pool_alive = self.has_pool(pool_id);
                        let stale = if pool_alive {
                            self.install_pinned_entry(
                                pool_id,
                                req.lease_slot,
                                req.lease_generation,
                                begin_seq,
                                Arc::clone(&entry),
                            )
                            .ok()
                        } else {
                            None
                        };
                        let installed = stale.is_some();
                        let stale_entry = stale.flatten();
                        let pool_still_alive = installed && self.has_pool(pool_id);
                        let raced = if installed && !pool_still_alive {
                            self.take_pinned_if_same(pool_id, req.lease_slot, &entry)
                        } else {
                            None
                        };
                        let reject_entry = if !installed { Some(entry) } else { None };
                        if reject_entry.is_some() || raced.is_some() || stale_entry.is_some() {
                            let active_cancels = Arc::clone(&self.active_cancels);
                            block_on_db(async move {
                                let _ = Self::release_pinned_entry(
                                    &active_cancels,
                                    pool_id,
                                    reject_entry,
                                )
                                .await;
                                let _ = Self::release_pinned_entry(&active_cancels, pool_id, raced)
                                    .await;
                                let _ = Self::release_pinned_entry(
                                    &active_cancels,
                                    pool_id,
                                    stale_entry,
                                )
                                .await;
                            });
                        }
                        if !pool_alive || (installed && !pool_still_alive) {
                            return Err(format!("unknown Db2 pool id {pool_id}"));
                        }
                        if !installed {
                            return Ok(Self::encode_stale_generation_err(req_id));
                        }
                        Ok(encode_dbrpc_response_frame(
                            &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                        ))
                    }
                    Err(err) => Ok(encode_db2_err(req_id, &err)),
                }
            }
            DbRpcOp::Commit => {
                let target = LeaseTarget {
                    pool_id,
                    slot: req.lease_slot,
                    generation: req.lease_generation,
                };
                let res = block_on_db(async move {
                    self.run_pinned_action(
                        target,
                        PinnedActionSpec {
                            op_name: "COMMIT",
                            allow_missing_or_unleased: false,
                            control: PinnedOpControl::Take,
                            op: PinnedControlOp::Commit,
                        },
                    )
                    .await
                });
                match res {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                    Err(err) => Ok(encode_db2_err(req_id, &err)),
                }
            }
            DbRpcOp::Rollback => {
                let target = LeaseTarget {
                    pool_id,
                    slot: req.lease_slot,
                    generation: req.lease_generation,
                };
                let res = if let Some(sp) = req.savepoint {
                    if let Err(err) = validate_identifier(&sp) {
                        return Ok(encode_db2_err(req_id, &err));
                    }
                    block_on_db(async move {
                        self.run_pinned_action(
                            target,
                            PinnedActionSpec {
                                op_name: "ROLLBACK TO SAVEPOINT",
                                allow_missing_or_unleased: false,
                                control: PinnedOpControl::Keep,
                                op: PinnedControlOp::RollbackToSavepoint(sp),
                            },
                        )
                        .await
                    })
                } else {
                    block_on_db(async move {
                        self.run_pinned_action(
                            target,
                            PinnedActionSpec {
                                op_name: "ROLLBACK",
                                allow_missing_or_unleased: true,
                                control: PinnedOpControl::Take,
                                op: PinnedControlOp::Rollback,
                            },
                        )
                        .await
                    })
                };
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
                if let Err(err) = validate_identifier(&sp) {
                    return Ok(encode_db2_err(req_id, &err));
                }
                let target = LeaseTarget {
                    pool_id,
                    slot: req.lease_slot,
                    generation: req.lease_generation,
                };
                let res = block_on_db(async move {
                    self.run_pinned_action(
                        target,
                        PinnedActionSpec {
                            op_name: "SAVEPOINT",
                            allow_missing_or_unleased: false,
                            control: PinnedOpControl::Keep,
                            op: PinnedControlOp::Savepoint(sp),
                        },
                    )
                    .await
                });
                match res {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                    Err(err) => Ok(encode_db2_err(req_id, &err)),
                }
            }
            DbRpcOp::Cancel => {
                if req.lease_generation > 0
                    && self
                        .check_cancel_lease_generation(
                            pool_id,
                            req.lease_slot,
                            req.lease_generation,
                        )
                        .is_err()
                {
                    return Ok(Self::encode_stale_generation_err(req_id));
                }
                let scope = CancelScope::for_request(pool_id, req.lease_slot, req.lease_generation);
                let handles = self.active_cancels.snapshot(scope);
                if handles.is_empty() {
                    return Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    ));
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
                    Some(err) => Ok(encode_db2_err(req_id, &err)),
                    None => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                }
            }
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
        let removed = self.pools.remove(pool_id);
        let drained = self.drain_pool_pinned(pool_id);
        if !drained.is_empty() {
            let active_cancels = Arc::clone(&self.active_cancels);
            block_on_db(async move {
                for pinned in drained {
                    let _ =
                        Self::release_pinned_entry(&active_cancels, pool_id, Some(pinned)).await;
                }
            });
        }
        self.active_cancels.clear_pool(pool_id);
        if let Some(pool) = removed {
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

    fn make_dbrpc_frame(
        op: DbRpcOp,
        request_id: u64,
        sql: Option<&str>,
        savepoint: Option<&str>,
    ) -> Vec<u8> {
        use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader};

        let hdr = DbRpcHeader::new(op, request_id, 0, 1);
        let mut frame = Vec::new();
        frame.extend_from_slice(&hdr.encode());
        frame.push(0x99);
        frame.push(DBRPC_VERSION as u8);
        frame.push(op as u8);
        frame.push(request_id as u8);
        frame.push(0);
        frame.push(1);
        match sql {
            Some(s) => {
                let b = s.as_bytes();
                frame.push(0xd9);
                frame.push(b.len() as u8);
                frame.extend_from_slice(b);
            }
            None => frame.push(0xc0),
        }
        frame.push(0x90);
        match savepoint {
            Some(sp) => {
                let b = sp.as_bytes();
                frame.push(0xd9);
                frame.push(b.len() as u8);
                frame.extend_from_slice(b);
            }
            None => frame.push(0xc0),
        }
        frame.push(0);
        frame
    }

    #[test]
    fn test_broker_cancel_idle_unsupported_closed_and_unknown_pool() {
        use crate::secrets::Db2StagedSecrets;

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
        let scope = CancelScope::Pinned {
            pool_id,
            slot: 0,
            generation: 1,
        };
        let guard = broker.active_cancels.register(scope, handle.clone());

        let err_resp = broker
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Cancel, 12, None, None))
            .expect("unsupported cancel encodes Db2Error");
        let expected_err = encode_db2_err(
            12,
            &Db2Error::not_supported(
                "Db2 server did not provide an RDB interrupt token; cancel is not supported",
            ),
        );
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
        assert!(broker.active_cancels.snapshot(scope).is_empty());

        broker.close_pool(pool_id);
        let missing_err = broker
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Cancel, 14, None, None))
            .expect_err("unknown pool must err");
        assert!(missing_err.contains("unknown Db2 pool id"));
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

    #[test]
    fn watermark_rejects_suspended_begin_cancelled_by_rollback_and_drained_execute() {
        let backend = Db2BrokerBackend::new_capsule_backend();
        let pool_id = 42u64;
        let slot = 0u32;

        let (seq_1, prev_1) = backend.begin_pinned_slot(pool_id, slot, 1).unwrap();
        assert!(prev_1.is_none());

        block_on_db(backend.run_pinned_action(
            LeaseTarget {
                pool_id,
                slot,
                generation: 2,
            },
            PinnedActionSpec {
                op_name: "ROLLBACK",
                allow_missing_or_unleased: true,
                control: PinnedOpControl::Take,
                op: PinnedControlOp::Rollback,
            },
        ))
        .unwrap();

        let dummy_conn: PinnedDb2Conn = Arc::new(tokio::sync::Mutex::new(None));
        assert!(
            backend
                .install_pinned_entry(pool_id, slot, 1, seq_1, Arc::clone(&dummy_conn))
                .is_err()
        );

        let (seq_2, prev_2) = backend.begin_pinned_slot(pool_id, slot, 2).unwrap();
        assert!(prev_2.is_none());
        let active_conn: PinnedDb2Conn = Arc::new(tokio::sync::Mutex::new(None));
        assert!(
            backend
                .install_pinned_entry(pool_id, slot, 2, seq_2, Arc::clone(&active_conn))
                .is_ok()
        );
        let (_, inspected) = backend
            .inspect_pinned_for_execute(pool_id, slot, 2)
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&inspected, &active_conn));

        backend.clear_stale_pinned_after_eviction(pool_id, slot, 3, &active_conn);
        let err = backend.error_on_drained_execute(pool_id, slot, 2);
        assert!(err.to_string().contains("stale lease generation"));
    }
}
