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
use vertebra_db::py_async::block_on_db;
use vertebra_db::py_broker::BrokerPoolRegistry;
use vertebra_db::py_cursor::lock_state;
use vertebra_db::{
    BrokerDbrpcHandler, BrokerEngineBackend, BrokerPoolBackend, DbRpcDecodedRequest,
    DbRpcEncodedResponse, DbRpcScalar, dispatch_dbrpc_request, encode_dbrpc_response_frame,
    encode_stale_generation_err,
};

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
    _permit: OwnedSemaphorePermit,
}

impl PooledSybaseSession {
    fn session_mut(&mut self) -> &mut SybaseSession {
        self.session.as_mut().expect("pooled session active")
    }

    fn cancel_state(&self) -> Arc<SybaseCancelState> {
        self.session
            .as_ref()
            .expect("pooled session active")
            .cancel_state()
    }

    async fn release(mut self) {
        if let Some(session) = self.session.take() {
            self.pool.release(session).await;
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

    async fn close_idle(&self) {
        self.closed.store(true, Ordering::Release);
        self.permits.close();
        let idle_sessions: Vec<SybaseSession> = {
            let mut idle = self.idle.lock().await;
            idle.drain(..).collect()
        };
        for session in idle_sessions {
            session.close().await;
        }
    }
}

type PinnedSybaseSession = Arc<AsyncMutex<Option<(u64, PooledSybaseSession)>>>;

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

enum PinnedTxOp {
    Commit,
    Rollback,
    Savepoint(String),
    RollbackToSavepoint(String),
}

struct PinnedActionSpec {
    op_name: &'static str,
    allow_missing_or_unleased: bool,
    control: PinnedOpControl,
    tx_op: PinnedTxOp,
}

#[derive(Default)]
struct PinnedSlotState {
    high_water_gen: u64,
    begin_seq: u64,
    entry: Option<PinnedSybaseSession>,
    active_cancel: Option<(u64, Arc<SybaseCancelState>)>,
}

enum PinnedActionLookup {
    Missing {
        allow: bool,
    },
    Active {
        pinned_sess: Option<PinnedSybaseSession>,
        evicted: Option<PinnedSybaseSession>,
        newer_evicted: bool,
    },
    Stale,
}

/// Shared-memory broker backend managing Sybase connection leases, `?`-rewritten SQL plans, and
/// broker-hosted native session pools.
#[derive(Clone)]
pub struct SybaseBrokerBackend {
    lease_table: Option<Arc<ShmLeaseTable>>,
    stmt_cache: Option<Arc<ShmStatementCache>>,
    pools: Arc<BrokerPoolRegistry<SybaseBrokerPool>>,
    pinned: Arc<StdMutex<HashMap<(u64, u32), PinnedSlotState>>>,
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
            pinned: Arc::new(StdMutex::new(HashMap::new())),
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
            pinned: Arc::new(StdMutex::new(HashMap::new())),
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

    fn stale_generation_err() -> SybaseError {
        SybaseError::new(
            SybaseErrorKind::Operational,
            "stale lease generation for active pinned transaction",
            None,
            None,
            false,
        )
    }

    fn encode_stale_generation(&self, pool_id: u64, req: &DbRpcDecodedRequest) -> Vec<u8> {
        let expected = lock_state(&self.pinned)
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
        let guard = lock_state(&self.pinned);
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
    ) -> Result<(u64, Option<PinnedSybaseSession>), ()> {
        let mut guard = lock_state(&self.pinned);
        let state = guard.entry((pool_id, lease_slot)).or_default();
        if lease_generation < state.high_water_gen {
            return Err(());
        }
        state.high_water_gen = lease_generation;
        state.begin_seq = state.begin_seq.wrapping_add(1);
        state.active_cancel = None;
        Ok((state.begin_seq, state.entry.take()))
    }

    fn inspect_pinned_for_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<Option<(u64, PinnedSybaseSession)>, ()> {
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
        target: &PinnedSybaseSession,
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
                state.active_cancel = None;
            }
        }
    }

    fn error_on_drained_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> SybaseError {
        let guard = lock_state(&self.pinned);
        if guard
            .get(&(pool_id, lease_slot))
            .is_some_and(|state| lease_generation < state.high_water_gen)
        {
            Self::stale_generation_err()
        } else {
            SybaseError::config("pinned transaction was closed or superseded")
        }
    }

    fn take_pinned_if_same(
        &self,
        pool_id: u64,
        lease_slot: u32,
        target: &PinnedSybaseSession,
    ) -> Option<PinnedSybaseSession> {
        let mut guard = lock_state(&self.pinned);
        let state = guard.get_mut(&(pool_id, lease_slot))?;
        if state
            .entry
            .as_ref()
            .is_some_and(|existing| Arc::ptr_eq(existing, target))
        {
            state.active_cancel = None;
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
        cancel_state: Arc<SybaseCancelState>,
        entry: PinnedSybaseSession,
    ) -> Result<Option<PinnedSybaseSession>, ()> {
        let mut guard = lock_state(&self.pinned);
        let Some(state) = guard.get_mut(&(pool_id, lease_slot)) else {
            return Err(());
        };
        if state.high_water_gen > lease_generation || state.begin_seq != begin_seq {
            return Err(());
        }
        state.active_cancel = Some((lease_generation, cancel_state));
        Ok(state.entry.replace(entry))
    }

    fn lookup_pinned_cancel_state(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<Option<Arc<SybaseCancelState>>, ()> {
        let guard = lock_state(&self.pinned);
        let Some(state) = guard.get(&(pool_id, lease_slot)) else {
            return Ok(None);
        };
        if lease_generation < state.high_water_gen {
            return Err(());
        }
        Ok(state
            .active_cancel
            .as_ref()
            .and_then(|(g, cancel)| (*g == lease_generation).then(|| Arc::clone(cancel))))
    }

    fn drain_pool_pinned(
        &self,
        pool_id: u64,
    ) -> Vec<(Option<Arc<SybaseCancelState>>, PinnedSybaseSession)> {
        let mut guard = lock_state(&self.pinned);
        let keys: Vec<(u64, u32)> = guard
            .keys()
            .copied()
            .filter(|(pid, _)| *pid == pool_id)
            .collect();
        keys.into_iter()
            .filter_map(|k| {
                guard.remove(&k).and_then(|state| {
                    let cancel = state.active_cancel.map(|(_, c)| c);
                    state.entry.map(|entry| (cancel, entry))
                })
            })
            .collect()
    }

    async fn rollback_and_release(mut pooled: PooledSybaseSession) -> Result<(), SybaseError> {
        let rb_res = pooled.session_mut().rollback().await;
        pooled.release().await;
        rb_res
    }

    async fn release_pinned_entry(entry: Option<PinnedSybaseSession>) -> Result<(), SybaseError> {
        if let Some(pinned_sess) = entry {
            let mut guard = pinned_sess.lock().await;
            if let Some((_, pooled)) = guard.take() {
                drop(guard);
                return Self::rollback_and_release(pooled).await;
            }
        }
        Ok(())
    }

    async fn release_pinned_entry_for_close(entry: PinnedSybaseSession) -> Result<(), SybaseError> {
        let mut guard = entry.lock().await;
        if let Some((_, mut pooled)) = guard.take() {
            drop(guard);
            pooled.session_mut().cancel.clear();
            return Self::rollback_and_release(pooled).await;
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
                        active_cancel: None,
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
            state.active_cancel = None;
            let evicted = state.entry.take();
            return PinnedActionLookup::Active {
                pinned_sess: None,
                evicted,
                newer_evicted: true,
            };
        }
        let pinned_sess = match control {
            PinnedOpControl::Keep => state.entry.as_ref().map(Arc::clone),
            PinnedOpControl::Take => {
                state.active_cancel = None;
                state.entry.take()
            }
        };
        PinnedActionLookup::Active {
            pinned_sess,
            evicted: None,
            newer_evicted: false,
        }
    }

    async fn run_pinned_action(
        &self,
        target: LeaseTarget,
        spec: PinnedActionSpec,
    ) -> Result<(), SybaseError> {
        let PinnedActionSpec {
            op_name,
            allow_missing_or_unleased,
            control,
            tx_op,
        } = spec;
        let lookup = self.lookup_pinned_action(&target, allow_missing_or_unleased, &control);
        match lookup {
            PinnedActionLookup::Missing { allow: true } => Ok(()),
            PinnedActionLookup::Missing { allow: false } => Err(SybaseError::config(format!(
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
                    Err(SybaseError::config(format!(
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
                    Err(SybaseError::config(format!(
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
                        Err(SybaseError::config(format!(
                            "cannot {op_name}: no transaction is in progress"
                        )))
                    };
                };
                if target.generation < pinned_gen {
                    return Err(Self::stale_generation_err());
                }
                match control {
                    PinnedOpControl::Keep => {
                        if let Some((_, pooled)) = guard.as_mut() {
                            Self::apply_pinned_tx_op(pooled.session_mut(), &tx_op).await?;
                        }
                        Ok(())
                    }
                    PinnedOpControl::Take => {
                        if let Some((_, mut pooled)) = guard.take() {
                            drop(guard);
                            let out = Self::apply_pinned_tx_op(pooled.session_mut(), &tx_op).await;
                            pooled.release().await;
                            out
                        } else if allow_missing_or_unleased {
                            Ok(())
                        } else {
                            Err(SybaseError::config(format!(
                                "cannot {op_name}: no transaction is in progress"
                            )))
                        }
                    }
                }
            }
        }
    }

    async fn apply_pinned_tx_op(
        sess: &mut SybaseSession,
        tx_op: &PinnedTxOp,
    ) -> Result<(), SybaseError> {
        match tx_op {
            PinnedTxOp::Commit => sess.commit().await,
            PinnedTxOp::Rollback => sess.rollback().await,
            PinnedTxOp::Savepoint(name) => sess.savepoint(name).await,
            PinnedTxOp::RollbackToSavepoint(name) => sess.rollback_to_savepoint(name).await,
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

fn encode_sybase_err(request_id: u64, err: &SybaseError) -> Vec<u8> {
    encode_dbrpc_response_frame(
        &DbRpcEncodedResponse::error(request_id, sybase_error_class(err.kind), err.to_string())
            .with_sqlstate(err.sqlstate.clone()),
    )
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

struct SybaseDbrpcDispatch<'a> {
    backend: &'a SybaseBrokerBackend,
    pool_id: u64,
}

impl SybaseDbrpcDispatch<'_> {
    fn require_pool(&self) -> Result<Arc<SybaseBrokerPool>, String> {
        self.backend
            .pools
            .get(self.pool_id)
            .ok_or_else(|| format!("unknown pool id {}", self.pool_id))
    }
}

impl BrokerDbrpcHandler for SybaseDbrpcDispatch<'_> {
    fn handle_execute(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let req_id = req.request_id;
        let raw_sql = req
            .sql
            .as_deref()
            .ok_or_else(|| "DBRPC Execute frame missing SQL".to_string())?;
        let (rewritten, _) = self.backend.resolve_or_rewrite_sql(raw_sql);
        let params: Vec<SybaseParam> = req.params.iter().map(scalar_to_sybase_param).collect();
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
        match block_on_db(async move {
            if let Some((_, pinned_sess)) = pinned {
                let mut stale_to_evict: Option<PooledSybaseSession> = None;
                {
                    let mut guard = pinned_sess.lock().await;
                    if let Some((pinned_gen, pooled)) = guard.as_mut() {
                        if *pinned_gen == req.lease_generation {
                            return execute_session_statement(
                                pooled.session_mut(),
                                &rewritten,
                                &params,
                            )
                            .await;
                        }
                        if req.lease_generation > *pinned_gen && *pinned_gen > 0 {
                            if let Some((_, sess)) = guard.take() {
                                stale_to_evict = Some(sess);
                            }
                        } else {
                            return Err(SybaseBrokerBackend::stale_generation_err());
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
                    let _ = SybaseBrokerBackend::rollback_and_release(stale).await;
                }
            }
            let mut pooled = pool.acquire().await?;
            let unpinned_lease =
                (req.lease_generation > 0).then_some((req.lease_slot, req.lease_generation));
            let cancel_guard = pool.register_unpinned_cancel(unpinned_lease, pooled.cancel_state());
            let res = execute_session_statement(pooled.session_mut(), &rewritten, &params).await;
            drop(cancel_guard);
            pooled.release().await;
            res
        }) {
            Ok(res) => {
                if res.columns.is_empty() {
                    Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, res.rows_affected.max(0), None),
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

    fn handle_execute_many(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
            req.request_id,
            "NotSupportedError",
            "EXECUTE_MANY is not supported in Sybase broker pool",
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
        let outcome: Result<PooledSybaseSession, SybaseError> = block_on_db(async move {
            let _ = SybaseBrokerBackend::release_pinned_entry(previous).await;
            let mut pooled = pool.acquire().await?;
            if let Err(err) = pooled.session_mut().begin(None).await {
                pooled.release().await;
                return Err(err);
            }
            Ok(pooled)
        });
        match outcome {
            Ok(pooled) => {
                let cancel_state = pooled.cancel_state();
                let entry = Arc::new(AsyncMutex::new(Some((req.lease_generation, pooled))));
                let pool_alive = self.backend.has_pool(self.pool_id);
                let stale = if pool_alive {
                    self.backend
                        .install_pinned_entry(
                            self.pool_id,
                            req.lease_slot,
                            req.lease_generation,
                            begin_seq,
                            cancel_state,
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
                        let _ = SybaseBrokerBackend::release_pinned_entry(reject_entry).await;
                        let _ = SybaseBrokerBackend::release_pinned_entry(raced).await;
                        let _ = SybaseBrokerBackend::release_pinned_entry(stale_entry).await;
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
            Err(err) => Ok(encode_sybase_err(req_id, &err)),
        }
    }

    fn handle_commit(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let outcome = block_on_db(async move {
            self.backend
                .run_pinned_action(
                    target,
                    PinnedActionSpec {
                        op_name: "COMMIT",
                        allow_missing_or_unleased: false,
                        control: PinnedOpControl::Take,
                        tx_op: PinnedTxOp::Commit,
                    },
                )
                .await
        });
        match outcome {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_sybase_err(req.request_id, &err)),
        }
    }

    fn handle_rollback(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let outcome = block_on_db(async move {
            self.backend
                .run_pinned_action(
                    target,
                    PinnedActionSpec {
                        op_name: "ROLLBACK",
                        allow_missing_or_unleased: true,
                        control: PinnedOpControl::Take,
                        tx_op: PinnedTxOp::Rollback,
                    },
                )
                .await
        });
        match outcome {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_sybase_err(req.request_id, &err)),
        }
    }

    fn handle_savepoint(&self, req: &DbRpcDecodedRequest, name: &str) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let sp = name.to_owned();
        let outcome = block_on_db(async move {
            self.backend
                .run_pinned_action(
                    target,
                    PinnedActionSpec {
                        op_name: "SAVEPOINT",
                        allow_missing_or_unleased: false,
                        control: PinnedOpControl::Keep,
                        tx_op: PinnedTxOp::Savepoint(sp),
                    },
                )
                .await
        });
        match outcome {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_sybase_err(req.request_id, &err)),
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
            "Sybase ASE does not support RELEASE SAVEPOINT",
        )))
    }

    fn handle_rollback_to_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let sp = name.to_owned();
        let outcome = block_on_db(async move {
            self.backend
                .run_pinned_action(
                    target,
                    PinnedActionSpec {
                        op_name: "ROLLBACK TO SAVEPOINT",
                        allow_missing_or_unleased: false,
                        control: PinnedOpControl::Keep,
                        tx_op: PinnedTxOp::RollbackToSavepoint(sp),
                    },
                )
                .await
        });
        match outcome {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_sybase_err(req.request_id, &err)),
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
            match self.backend.lookup_pinned_cancel_state(
                self.pool_id,
                req.lease_slot,
                req.lease_generation,
            ) {
                Err(()) => return Ok(self.backend.encode_stale_generation(self.pool_id, req)),
                Ok(Some(cancel)) => cancel.trigger(),
                Ok(None) => {}
            }
            pool.cancel_leased(req.lease_slot, req.lease_generation);
        } else {
            pool.cancel_unleased();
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
        let dispatch = SybaseDbrpcDispatch {
            backend: self,
            pool_id,
        };
        dispatch_dbrpc_request(&dispatch, frame)
    }

    fn close_pool(&self, pool_id: u64) {
        let removed = self.pools.remove(pool_id);
        if let Some(ref pool) = removed {
            pool.begin_close();
        }
        let drained = self.drain_pool_pinned(pool_id);
        for (cancel, _) in &drained {
            if let Some(c) = cancel {
                c.trigger();
            }
        }
        if !drained.is_empty() || removed.is_some() {
            block_on_db(async move {
                for (_, pinned) in drained {
                    let _ = Self::release_pinned_entry_for_close(pinned).await;
                }
                if let Some(pool) = removed {
                    pool.close_idle().await;
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::SybaseErrorKind;
    use vertebra_core::dbrpc::DbRpcOp;
    use vertebra_db::dbrpc_test_codec::decode_response;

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
        assert!(after_close.contains("unknown pool id"));

        server.abort();
    }
}
