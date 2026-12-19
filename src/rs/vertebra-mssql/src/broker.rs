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
use vertebra_db::py_async::block_on_db;
use vertebra_db::py_broker::BrokerPoolRegistry;
use vertebra_db::{
    BrokerDbrpcHandler, BrokerEngineBackend, BrokerPoolBackend, DbRpcDecodedRequest,
    DbRpcEncodedResponse, DbRpcScalar, dispatch_dbrpc_request, encode_dbrpc_response_frame,
    encode_stale_generation_err, rewrite_mssql_placeholders,
};

use crate::codecs::{MssqlCellValue, MssqlQueryResult, format_numeric};
use crate::config::MssqlClientConfig;
use crate::errors::{MssqlError, MssqlErrorKind};
use crate::params::MssqlParam;
use crate::transport::{MssqlCancelHandle, MssqlSession};

struct MssqlBrokerPool {
    config: MssqlClientConfig,
    idle: AsyncMutex<VecDeque<MssqlSession>>,
    permits: Arc<Semaphore>,
    closed: AtomicBool,
    next_cancel_id: AtomicU64,
    active_cancels: StdMutex<HashMap<u64, MssqlCancelHandle>>,
}

struct PooledMssqlGuard {
    pool: Arc<MssqlBrokerPool>,
    session: Option<MssqlSession>,
    permit: Option<OwnedSemaphorePermit>,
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
        let sess = self.session.take();
        let permit = self.permit.take();
        if let Some(sess) = sess {
            self.pool.release_session(sess).await;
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
        Ok(PooledMssqlGuard {
            pool: Arc::clone(self),
            session: Some(sess),
            permit: Some(permit),
        })
    }

    async fn release_session(&self, sess: MssqlSession) {
        if !sess.is_broken() && !sess.in_transaction() && !self.closed.load(Ordering::Acquire) {
            let mut idle = self.idle.lock().await;
            if !self.closed.load(Ordering::Acquire) {
                idle.push_back(sess);
                return;
            }
        }
        let _ = sess.close().await;
    }

    fn next_cancel_token(&self) -> u64 {
        self.next_cancel_id.fetch_add(1, Ordering::Relaxed)
    }

    fn register_unpinned_cancel(&self, handle: MssqlCancelHandle) -> u64 {
        let token = self.next_cancel_token();
        let mut guard = self
            .active_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(token, handle);
        token
    }

    fn unregister_unpinned_cancel(&self, token: u64) {
        let mut guard = self
            .active_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.remove(&token);
    }

    fn cancel_unpinned(&self) {
        let handles: Vec<MssqlCancelHandle> = {
            let guard = self
                .active_cancels
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.values().cloned().collect()
        };
        for handle in handles {
            handle.trigger_now();
        }
    }

    fn mark_closing(&self) {
        self.closed.store(true, Ordering::Release);
        self.permits.close();
    }

    async fn close(&self) {
        self.mark_closing();
        {
            let mut guard = self
                .active_cancels
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.clear();
        }
        let drained: Vec<MssqlSession> = {
            let mut idle = self.idle.lock().await;
            idle.drain(..).collect()
        };
        for sess in drained {
            let _ = sess.close().await;
        }
    }
}

type PinnedMssqlSession = Arc<AsyncMutex<Option<(u64, PooledMssqlGuard)>>>;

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

enum PinnedMssqlOp {
    Commit,
    Rollback,
    Savepoint(String),
    RollbackToSavepoint(String),
}

struct PinnedActionSpec {
    op_name: &'static str,
    allow_missing_or_unleased: bool,
    control: PinnedOpControl,
    op: PinnedMssqlOp,
}

#[derive(Default)]
struct PinnedSlotState {
    high_water_gen: u64,
    begin_seq: u64,
    entry: Option<PinnedMssqlSession>,
    active_cancels: HashMap<u64, (u64, MssqlCancelHandle)>,
}

enum PinnedActionLookup {
    Missing {
        allow: bool,
    },
    Active {
        pinned_sess: Option<PinnedMssqlSession>,
        evicted: Option<PinnedMssqlSession>,
        newer_evicted: bool,
    },
    Stale,
}

enum MssqlExecOutcome {
    Rows(MssqlQueryResult),
    Count(u64),
}

/// Shared-memory broker backend managing MSSQL connection leases, `@P1` statement plans, and
/// broker-hosted TDS connection pools.
#[derive(Clone)]
pub struct MssqlBrokerBackend {
    lease_table: Option<Arc<ShmLeaseTable>>,
    stmt_cache: Option<Arc<ShmStatementCache>>,
    pools: Arc<BrokerPoolRegistry<MssqlBrokerPool>>,
    pinned: Arc<StdMutex<HashMap<(u64, u32), PinnedSlotState>>>,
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
        Ok(Self {
            lease_table: Some(Arc::new(table)),
            stmt_cache: cache,
            pools: Arc::new(BrokerPoolRegistry::new()),
            pinned: Arc::new(StdMutex::new(HashMap::new())),
        })
    }

    /// Construct a lightweight capsule backend that manages broker-hosted TDS pools lazily without
    /// eagerly allocating a client-side `ShmLeaseTable`.
    #[must_use]
    pub fn new_capsule_backend() -> Self {
        Self {
            lease_table: None,
            stmt_cache: None,
            pools: Arc::new(BrokerPoolRegistry::new()),
            pinned: Arc::new(StdMutex::new(HashMap::new())),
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

    fn stale_generation_err() -> MssqlError {
        MssqlError::new(
            MssqlErrorKind::Operational,
            "stale lease generation for active pinned transaction",
            None,
            None,
            false,
        )
    }

    fn encode_stale_generation(&self, pool_id: u64, req: &DbRpcDecodedRequest) -> Vec<u8> {
        let expected = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&(pool_id, req.lease_slot))
            .map_or(req.lease_generation, |s| s.high_water_gen);
        encode_stale_generation_err(
            req.request_id,
            req.lease_slot,
            expected,
            req.lease_generation,
        )
    }

    fn check_active_pinned_generation(
        &self,
        pool_id: u64,
        req: &DbRpcDecodedRequest,
        op_name: &'static str,
    ) -> Result<(), Vec<u8>> {
        let guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(state) = guard.get(&(pool_id, req.lease_slot)) else {
            return Err(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "InterfaceError",
                format!("cannot {op_name}: no transaction is in progress"),
            )));
        };
        if req.lease_generation < state.high_water_gen {
            let expected = state.high_water_gen;
            drop(guard);
            return Err(encode_stale_generation_err(
                req.request_id,
                req.lease_slot,
                expected,
                req.lease_generation,
            ));
        }
        if state.entry.is_none() || req.lease_generation != state.high_water_gen {
            return Err(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "InterfaceError",
                format!("cannot {op_name}: no transaction is in progress"),
            )));
        }
        Ok(())
    }

    fn has_pool(&self, pool_id: u64) -> bool {
        self.pools.get(pool_id).is_some()
    }

    fn begin_pinned_slot(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<(u64, Option<PinnedMssqlSession>), ()> {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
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
    ) -> Result<Option<(u64, PinnedMssqlSession)>, ()> {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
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
        target: &PinnedMssqlSession,
    ) {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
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

    fn clear_broken_pinned(&self, pool_id: u64, lease_slot: u32, target: &PinnedMssqlSession) {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(state) = guard.get_mut(&(pool_id, lease_slot))
            && state
                .entry
                .as_ref()
                .is_some_and(|existing| Arc::ptr_eq(existing, target))
        {
            state.entry = None;
        }
    }

    fn error_on_drained_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> MssqlError {
        let guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard
            .get(&(pool_id, lease_slot))
            .is_some_and(|state| lease_generation < state.high_water_gen)
        {
            Self::stale_generation_err()
        } else {
            MssqlError::config("pinned transaction was closed or superseded")
        }
    }

    fn register_slot_cancel(
        &self,
        pool_id: u64,
        lease_slot: u32,
        token: u64,
        lease_generation: u64,
        handle: MssqlCancelHandle,
    ) {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = guard.entry((pool_id, lease_slot)).or_default();
        if lease_generation >= state.high_water_gen {
            state.high_water_gen = lease_generation;
            state
                .active_cancels
                .insert(token, (lease_generation, handle));
        }
    }

    fn unregister_slot_cancel(&self, pool_id: u64, lease_slot: u32, token: u64) {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(state) = guard.get_mut(&(pool_id, lease_slot)) {
            state.active_cancels.remove(&token);
        }
    }

    fn cancel_slot(&self, pool_id: u64, lease_slot: u32, lease_generation: u64) -> Result<(), ()> {
        let handles: Vec<MssqlCancelHandle> = {
            let guard = self
                .pinned
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(state) = guard.get(&(pool_id, lease_slot)) else {
                return Ok(());
            };
            if lease_generation < state.high_water_gen {
                return Err(());
            }
            state
                .active_cancels
                .values()
                .filter(|(active_gen, _)| *active_gen <= lease_generation)
                .map(|(_, handle)| handle.clone())
                .collect()
        };
        for handle in handles {
            handle.trigger_now();
        }
        Ok(())
    }

    fn take_pinned_if_same(
        &self,
        pool_id: u64,
        lease_slot: u32,
        target: &PinnedMssqlSession,
    ) -> Option<PinnedMssqlSession> {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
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
        entry: PinnedMssqlSession,
    ) -> Result<Option<PinnedMssqlSession>, ()> {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(state) = guard.get_mut(&(pool_id, lease_slot)) else {
            return Err(());
        };
        if state.high_water_gen > lease_generation || state.begin_seq != begin_seq {
            return Err(());
        }
        Ok(state.entry.replace(entry))
    }

    fn drain_pool_pinned(&self, pool_id: u64) -> Vec<PinnedMssqlSession> {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let keys: Vec<(u64, u32)> = guard
            .keys()
            .copied()
            .filter(|(pid, _)| *pid == pool_id)
            .collect();
        keys.into_iter()
            .filter_map(|k| guard.remove(&k).and_then(|state| state.entry))
            .collect()
    }

    async fn rollback_and_release(mut guard: PooledMssqlGuard) -> Result<(), MssqlError> {
        let rb_res = if !guard.is_broken() && guard.session_mut().in_transaction() {
            guard.session_mut().rollback_transaction().await
        } else {
            Ok(())
        };
        guard.release().await;
        rb_res
    }

    async fn release_pinned_entry(entry: Option<PinnedMssqlSession>) -> Result<(), MssqlError> {
        if let Some(pinned_sess) = entry {
            let mut guard = pinned_sess.lock().await;
            if let Some((_, pooled)) = guard.take() {
                drop(guard);
                return Self::rollback_and_release(pooled).await;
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
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(state) = guard.get_mut(&(target.pool_id, target.slot)) else {
            if allow_missing_or_unleased && target.generation > 0 {
                guard.insert(
                    (target.pool_id, target.slot),
                    PinnedSlotState {
                        high_water_gen: target.generation,
                        begin_seq: 1,
                        entry: None,
                        active_cancels: HashMap::new(),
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
                pinned_sess: None,
                evicted,
                newer_evicted: true,
            };
        }
        let pinned_sess = match control {
            PinnedOpControl::Keep => state.entry.as_ref().map(Arc::clone),
            PinnedOpControl::Take => state.entry.take(),
        };
        PinnedActionLookup::Active {
            pinned_sess,
            evicted: None,
            newer_evicted: false,
        }
    }

    async fn run_pinned_action(
        &self,
        pool: &MssqlBrokerPool,
        target: LeaseTarget,
        spec: PinnedActionSpec,
    ) -> Result<(), MssqlError> {
        let PinnedActionSpec {
            op_name,
            allow_missing_or_unleased,
            control,
            op,
        } = spec;
        let lookup = self.lookup_pinned_action(&target, allow_missing_or_unleased, &control);
        match lookup {
            PinnedActionLookup::Missing { allow: true } => Ok(()),
            PinnedActionLookup::Missing { allow: false } => Err(MssqlError::config(format!(
                "cannot {op_name}: no transaction is in progress"
            ))),
            PinnedActionLookup::Stale => Err(Self::stale_generation_err()),
            PinnedActionLookup::Active {
                evicted: Some(evicted),
                newer_evicted: true,
                ..
            } => {
                Self::release_pinned_entry(Some(evicted)).await?;
                if allow_missing_or_unleased {
                    Ok(())
                } else {
                    Err(MssqlError::config(format!(
                        "cannot {op_name}: no transaction is in progress for lease generation"
                    )))
                }
            }
            PinnedActionLookup::Active {
                pinned_sess: None, ..
            } => {
                if allow_missing_or_unleased {
                    Ok(())
                } else {
                    Err(MssqlError::config(format!(
                        "cannot {op_name}: no transaction is in progress"
                    )))
                }
            }
            PinnedActionLookup::Active {
                pinned_sess: Some(pinned_sess),
                ..
            } => {
                let mut guard = pinned_sess.lock().await;
                let Some(pinned_gen) = guard.as_ref().map(|(g, _)| *g) else {
                    return if allow_missing_or_unleased {
                        Ok(())
                    } else {
                        Err(MssqlError::config(format!(
                            "cannot {op_name}: no transaction is in progress"
                        )))
                    };
                };
                if target.generation < pinned_gen {
                    return Err(Self::stale_generation_err());
                }
                match control {
                    PinnedOpControl::Keep => {
                        let out = if let Some((_, pooled)) = guard.as_mut() {
                            let sess = pooled.session_mut();
                            let _cancel = ActiveCancelGuard::arm_for_target(
                                self,
                                pool,
                                target,
                                sess.mssql_cancel_handle(),
                            );
                            Self::apply_pinned_op(sess, &op).await
                        } else {
                            Ok(())
                        };
                        let is_broken = guard.as_ref().is_some_and(|(_, p)| p.is_broken());
                        if is_broken && let Some((_, broken_pooled)) = guard.take() {
                            drop(guard);
                            self.clear_broken_pinned(target.pool_id, target.slot, &pinned_sess);
                            broken_pooled.release().await;
                        }
                        out
                    }
                    PinnedOpControl::Take => {
                        if let Some((_, mut pooled)) = guard.take() {
                            drop(guard);
                            let out = if pooled.is_broken() {
                                match op {
                                    PinnedMssqlOp::Rollback => Ok(()),
                                    _ => Err(MssqlError::new(
                                        MssqlErrorKind::ConnectionFailure,
                                        "cannot COMMIT: pinned MSSQL session is broken",
                                        Some("08001"),
                                        None,
                                        true,
                                    )),
                                }
                            } else {
                                let sess = pooled.session_mut();
                                let _cancel = ActiveCancelGuard::arm_for_target(
                                    self,
                                    pool,
                                    target,
                                    sess.mssql_cancel_handle(),
                                );
                                Self::apply_pinned_op(sess, &op).await
                            };
                            pooled.release().await;
                            out
                        } else {
                            Ok(())
                        }
                    }
                }
            }
        }
    }

    async fn apply_pinned_op(
        sess: &mut MssqlSession,
        op: &PinnedMssqlOp,
    ) -> Result<(), MssqlError> {
        match op {
            PinnedMssqlOp::Commit => sess.commit_transaction().await,
            PinnedMssqlOp::Rollback => sess.rollback_transaction().await,
            PinnedMssqlOp::Savepoint(sp) => sess.save_transaction(sp).await,
            PinnedMssqlOp::RollbackToSavepoint(sp) => sess.rollback_to_savepoint(sp).await,
        }
    }
}

enum CancelGuardTarget<'a> {
    Pool(&'a MssqlBrokerPool),
    Slot(&'a MssqlBrokerBackend, u64, u32),
}

struct ActiveCancelGuard<'a> {
    target: CancelGuardTarget<'a>,
    token: u64,
}

impl<'a> ActiveCancelGuard<'a> {
    fn arm_pool(pool: &'a MssqlBrokerPool, handle: MssqlCancelHandle) -> Self {
        let token = pool.register_unpinned_cancel(handle);
        Self {
            target: CancelGuardTarget::Pool(pool),
            token,
        }
    }

    fn arm_slot(
        backend: &'a MssqlBrokerBackend,
        pool: &MssqlBrokerPool,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
        handle: MssqlCancelHandle,
    ) -> Self {
        let token = pool.next_cancel_token();
        backend.register_slot_cancel(pool_id, lease_slot, token, lease_generation, handle);
        Self {
            target: CancelGuardTarget::Slot(backend, pool_id, lease_slot),
            token,
        }
    }

    fn arm_for_target(
        backend: &'a MssqlBrokerBackend,
        pool: &'a MssqlBrokerPool,
        target: LeaseTarget,
        handle: MssqlCancelHandle,
    ) -> Self {
        if target.generation > 0 {
            Self::arm_slot(
                backend,
                pool,
                target.pool_id,
                target.slot,
                target.generation,
                handle,
            )
        } else {
            Self::arm_pool(pool, handle)
        }
    }
}

impl Drop for ActiveCancelGuard<'_> {
    fn drop(&mut self) {
        match self.target {
            CancelGuardTarget::Pool(pool) => pool.unregister_unpinned_cancel(self.token),
            CancelGuardTarget::Slot(backend, pool_id, lease_slot) => {
                backend.unregister_slot_cancel(pool_id, lease_slot, self.token);
            }
        }
    }
}

async fn run_mssql_exec(
    backend: &MssqlBrokerBackend,
    pool: &MssqlBrokerPool,
    target: LeaseTarget,
    sess: &mut MssqlSession,
    sql: &str,
    params: &[MssqlParam],
    returns_rows: bool,
) -> Result<MssqlExecOutcome, MssqlError> {
    let _cancel =
        ActiveCancelGuard::arm_for_target(backend, pool, target, sess.mssql_cancel_handle());
    if returns_rows {
        sess.execute_query(sql, params)
            .await
            .map(MssqlExecOutcome::Rows)
    } else {
        sess.execute_dml(sql, params)
            .await
            .map(MssqlExecOutcome::Count)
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

fn encode_mssql_err(request_id: u64, err: &MssqlError) -> Vec<u8> {
    encode_dbrpc_response_frame(
        &DbRpcEncodedResponse::error(request_id, mssql_error_class(err.kind), err.to_string())
            .with_sqlstate(err.sqlstate.clone()),
    )
}

impl BrokerEngineBackend for MssqlBrokerBackend {
    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_MSSQL
    }

    fn dialect_name(&self) -> &'static str {
        "mssql"
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        self.resolve_or_rewrite_sql(sql)
    }
}

struct MssqlDbrpcDispatch<'a> {
    backend: &'a MssqlBrokerBackend,
    pool_id: u64,
}

impl MssqlDbrpcDispatch<'_> {
    fn require_pool(&self) -> Result<Arc<MssqlBrokerPool>, String> {
        self.backend
            .pools
            .get(self.pool_id)
            .ok_or_else(|| format!("unknown pool id {}", self.pool_id))
    }
}

impl BrokerDbrpcHandler for MssqlDbrpcDispatch<'_> {
    fn handle_execute(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let req_id = req.request_id;
        let raw_sql = req
            .sql
            .as_deref()
            .ok_or_else(|| "DBRPC Execute frame missing SQL".to_string())?;
        let (compiled_sql, _) = self.backend.resolve_or_rewrite_sql(raw_sql);
        let returns_rows = mssql_sql_returns_rows(&compiled_sql);
        let params: Vec<MssqlParam> = req.params.iter().map(scalar_to_mssql_param).collect();
        let exec_target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let pinned = if req.lease_generation > 0 {
            match self.backend.inspect_pinned_for_execute(
                self.pool_id,
                req.lease_slot,
                req.lease_generation,
            ) {
                Ok(found) => found,
                Err(()) => {
                    return Ok(self.backend.encode_stale_generation(self.pool_id, req));
                }
            }
        } else {
            None
        };
        let pool_id = self.pool_id;
        let outcome: Result<MssqlExecOutcome, MssqlError> = block_on_db(async move {
            if let Some((_, pinned_sess)) = pinned {
                let mut stale_to_evict: Option<PooledMssqlGuard> = None;
                {
                    let mut guard = pinned_sess.lock().await;
                    if let Some((pinned_gen, pooled)) = guard.as_mut() {
                        if *pinned_gen == req.lease_generation {
                            let res = run_mssql_exec(
                                self.backend,
                                &pool,
                                exec_target,
                                pooled.session_mut(),
                                &compiled_sql,
                                &params,
                                returns_rows,
                            )
                            .await;
                            if pooled.is_broken()
                                && let Some((_, broken_pooled)) = guard.take()
                            {
                                drop(guard);
                                self.backend.clear_broken_pinned(
                                    pool_id,
                                    req.lease_slot,
                                    &pinned_sess,
                                );
                                broken_pooled.release().await;
                            }
                            return res;
                        }
                        if req.lease_generation > *pinned_gen && *pinned_gen > 0 {
                            if let Some((_, p)) = guard.take() {
                                stale_to_evict = Some(p);
                            }
                        } else {
                            return Err(MssqlBrokerBackend::stale_generation_err());
                        }
                    } else {
                        drop(guard);
                        return Err(self.backend.error_on_drained_execute(
                            pool_id,
                            req.lease_slot,
                            req.lease_generation,
                        ));
                    }
                }
                if let Some(stale) = stale_to_evict {
                    self.backend.clear_stale_pinned_after_eviction(
                        pool_id,
                        req.lease_slot,
                        req.lease_generation,
                        &pinned_sess,
                    );
                    let _ = MssqlBrokerBackend::rollback_and_release(stale).await;
                }
            }
            let mut pooled = pool.acquire_session().await?;
            let res = run_mssql_exec(
                self.backend,
                &pool,
                exec_target,
                pooled.session_mut(),
                &compiled_sql,
                &params,
                returns_rows,
            )
            .await;
            pooled.release().await;
            res
        });
        match outcome {
            Ok(MssqlExecOutcome::Rows(res)) => {
                let cols = res.columns.into_iter().map(|c| c.name).collect();
                let rows = res
                    .rows
                    .iter()
                    .map(|r| r.iter().map(mssql_cell_to_scalar).collect())
                    .collect();
                Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_rows(
                    req_id,
                    i64::try_from(res.rows_affected).unwrap_or(i64::MAX),
                    cols,
                    rows,
                )))
            }
            Ok(MssqlExecOutcome::Count(affected)) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(
                    req_id,
                    i64::try_from(affected).unwrap_or(i64::MAX),
                    None,
                ),
            )),
            Err(err) => Ok(encode_mssql_err(req_id, &err)),
        }
    }

    fn handle_execute_many(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
            req.request_id,
            "NotSupportedError",
            "EXECUTE_MANY is not supported in MSSQL broker pool",
        )))
    }

    fn handle_begin(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let req_id = req.request_id;
        if req.lease_generation == 0 {
            return Err("DBRPC Begin frame requires non-zero lease_generation".to_string());
        }
        let (begin_seq, previous) =
            match self
                .backend
                .begin_pinned_slot(self.pool_id, req.lease_slot, req.lease_generation)
            {
                Ok(res) => res,
                Err(()) => return Ok(self.backend.encode_stale_generation(self.pool_id, req)),
            };
        let outcome: Result<PooledMssqlGuard, MssqlError> = block_on_db(async move {
            let _ = MssqlBrokerBackend::release_pinned_entry(previous).await;
            let mut pooled = pool.acquire_session().await?;
            if let Err(err) = pooled.session_mut().begin_transaction(None).await {
                pooled.release().await;
                return Err(err);
            }
            Ok(pooled)
        });
        match outcome {
            Ok(pooled) => {
                let entry = Arc::new(AsyncMutex::new(Some((req.lease_generation, pooled))));
                let pool_alive = self.backend.has_pool(self.pool_id);
                let stale = if pool_alive {
                    self.backend
                        .install_pinned_entry(
                            self.pool_id,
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
                let pool_still_alive = installed && self.backend.has_pool(self.pool_id);
                let raced = if installed && !pool_still_alive {
                    self.backend
                        .take_pinned_if_same(self.pool_id, req.lease_slot, &entry)
                } else {
                    None
                };
                let reject_entry = if !installed { Some(entry) } else { None };
                if reject_entry.is_some() || raced.is_some() || stale_entry.is_some() {
                    block_on_db(async move {
                        let _ = MssqlBrokerBackend::release_pinned_entry(reject_entry).await;
                        let _ = MssqlBrokerBackend::release_pinned_entry(raced).await;
                        let _ = MssqlBrokerBackend::release_pinned_entry(stale_entry).await;
                    });
                }
                if !pool_alive || (installed && !pool_still_alive) {
                    return Err(format!("unknown pool id {}", self.pool_id));
                }
                if !installed {
                    return Ok(self.backend.encode_stale_generation(self.pool_id, req));
                }
                Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                ))
            }
            Err(err) => Ok(encode_mssql_err(req_id, &err)),
        }
    }

    fn handle_commit(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let outcome = block_on_db(async move {
            self.backend
                .run_pinned_action(
                    &pool,
                    target,
                    PinnedActionSpec {
                        op_name: "COMMIT",
                        allow_missing_or_unleased: false,
                        control: PinnedOpControl::Take,
                        op: PinnedMssqlOp::Commit,
                    },
                )
                .await
        });
        match outcome {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_mssql_err(req.request_id, &err)),
        }
    }

    fn handle_rollback(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let outcome = block_on_db(async move {
            self.backend
                .run_pinned_action(
                    &pool,
                    target,
                    PinnedActionSpec {
                        op_name: "ROLLBACK",
                        allow_missing_or_unleased: true,
                        control: PinnedOpControl::Take,
                        op: PinnedMssqlOp::Rollback,
                    },
                )
                .await
        });
        match outcome {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_mssql_err(req.request_id, &err)),
        }
    }

    fn handle_savepoint(&self, req: &DbRpcDecodedRequest, name: &str) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let sp = name.to_owned();
        let outcome = block_on_db(async move {
            self.backend
                .run_pinned_action(
                    &pool,
                    target,
                    PinnedActionSpec {
                        op_name: "SAVEPOINT",
                        allow_missing_or_unleased: false,
                        control: PinnedOpControl::Keep,
                        op: PinnedMssqlOp::Savepoint(sp),
                    },
                )
                .await
        });
        match outcome {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_mssql_err(req.request_id, &err)),
        }
    }

    fn handle_release_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        _name: &str,
    ) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        if let Err(err_frame) =
            self.backend
                .check_active_pinned_generation(self.pool_id, req, "RELEASE SAVEPOINT")
        {
            return Ok(err_frame);
        }
        Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
            req.request_id,
            "NotSupportedError",
            "SQL Server does not support RELEASE SAVEPOINT",
        )))
    }

    fn handle_rollback_to_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let sp = name.to_owned();
        let outcome = block_on_db(async move {
            self.backend
                .run_pinned_action(
                    &pool,
                    target,
                    PinnedActionSpec {
                        op_name: "ROLLBACK TO SAVEPOINT",
                        allow_missing_or_unleased: false,
                        control: PinnedOpControl::Keep,
                        op: PinnedMssqlOp::RollbackToSavepoint(sp),
                    },
                )
                .await
        });
        match outcome {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_mssql_err(req.request_id, &err)),
        }
    }

    fn handle_fetch_chunk(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
            req.request_id,
            "DataError",
            "unknown or exhausted cursor for FETCH_CHUNK",
        )))
    }

    fn handle_cancel(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        if req.lease_generation > 0 {
            if self
                .backend
                .cancel_slot(self.pool_id, req.lease_slot, req.lease_generation)
                .is_err()
            {
                return Ok(self.backend.encode_stale_generation(self.pool_id, req));
            }
        } else {
            pool.cancel_unpinned();
        }
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
    }

    fn handle_close(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
    }
}

impl BrokerPoolBackend for MssqlBrokerBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        if max_size == 0 {
            return Err("MSSQL pool max_size must be >= 1".to_string());
        }
        let mut cfg = MssqlClientConfig::from_dsn(dsn).map_err(|e| e.to_string())?;
        cfg.pool_size = max_size;
        cfg.validate().map_err(|e| e.to_string())?;
        let pool = Arc::new(MssqlBrokerPool::new(cfg));
        Ok(self.pools.register(pool))
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        let dispatch = MssqlDbrpcDispatch {
            backend: self,
            pool_id,
        };
        dispatch_dbrpc_request(&dispatch, frame)
    }

    fn close_pool(&self, pool_id: u64) {
        let removed = self.pools.remove(pool_id);
        if let Some(ref pool) = removed {
            pool.mark_closing();
        }
        let drained = self.drain_pool_pinned(pool_id);
        if !drained.is_empty() || removed.is_some() {
            block_on_db(async move {
                for pinned in drained {
                    let _ = Self::release_pinned_entry(Some(pinned)).await;
                }
                if let Some(pool) = removed {
                    pool.close().await;
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn drained_execute_always_errors_even_for_newer_generation() {
        let backend = MssqlBrokerBackend::new_capsule_backend();
        let pool_id = 7u64;
        let slot = 1u32;
        let _ = backend.begin_pinned_slot(pool_id, slot, 2).unwrap();

        let stale_err = backend.error_on_drained_execute(pool_id, slot, 1);
        assert!(stale_err.to_string().contains("stale lease generation"));

        let same_err = backend.error_on_drained_execute(pool_id, slot, 2);
        assert!(
            same_err
                .to_string()
                .contains("pinned transaction was closed or superseded")
        );

        let newer_err = backend.error_on_drained_execute(pool_id, slot, 3);
        assert!(
            newer_err
                .to_string()
                .contains("pinned transaction was closed or superseded")
        );
    }
}
