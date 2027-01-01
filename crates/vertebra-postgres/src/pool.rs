//! Concrete Rust physical PostgreSQL connection pool (`PostgresPool`, `PostgresPoolOptions`, `PooledConnection`, `PoolStats`).

use std::collections::VecDeque;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::cloud::material::{Clock, CloudConnector, SystemClock};
use crate::config::PostgresConfig;
use crate::credentials::ScopedTokenProvider;
use crate::errors::PostgresError;
use crate::session::statements::PoolerMode;
use crate::session::{ExchangeState, PostgresConnection, establish_postgres_connection};

/// Validated configuration for [`PostgresPool`] sizing, deadlines, and preparation policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostgresPoolOptions {
    /// Connection pooler topology mode (`Direct` by default).
    pub pooler_mode: PoolerMode,
    /// Whether protocol-level prepared statement caching across a transaction pooler is explicitly enabled.
    pub protocol_level_pooler_cache: bool,
    /// Per-session prepared statement LRU cache capacity (`256` by default; `0` disables caching).
    pub statement_cache_size: usize,
    /// Minimum warm connections established lazily on first acquisition (`1` by default).
    pub min_size: usize,
    /// Maximum concurrent physical connections (`10` by default; must be `>= 1` and `>= min_size`).
    pub max_size: usize,
    /// Maximum time to wait for a pooled connection lease including dial (`30s` by default).
    pub acquire_timeout: Duration,
    /// Maximum time to reset a returned lease (`ROLLBACK` + `DISCARD ALL` + GUC restore; `10s` by default).
    pub reset_timeout: Duration,
    /// Maximum time for [`PostgresPool::close`] to drain active leases (`30s` by default).
    pub close_timeout: Duration,
    /// Optional maximum idle age before an idle socket is evicted on acquisition.
    pub max_idle_lifetime: Option<Duration>,
    /// Optional maximum total connection age before retirement.
    pub max_lifetime: Option<Duration>,
}

impl Default for PostgresPoolOptions {
    fn default() -> Self {
        Self {
            pooler_mode: PoolerMode::Direct,
            protocol_level_pooler_cache: false,
            statement_cache_size: 256,
            min_size: 1,
            max_size: 10,
            acquire_timeout: Duration::from_secs(30),
            reset_timeout: Duration::from_secs(10),
            close_timeout: Duration::from_secs(30),
            max_idle_lifetime: None,
            max_lifetime: None,
        }
    }
}

impl PostgresPoolOptions {
    /// Validate pool sizing and timeout invariants in memory.
    pub fn validate(&self) -> Result<(), PostgresError> {
        if self.max_size == 0 {
            return Err(PostgresError::Config(
                "PostgresPoolOptions.max_size must be >= 1".to_string(),
            ));
        }
        if self.min_size > self.max_size {
            return Err(PostgresError::Config(format!(
                "PostgresPoolOptions.min_size ({}) cannot exceed max_size ({})",
                self.min_size, self.max_size
            )));
        }
        if self.acquire_timeout.is_zero() {
            return Err(PostgresError::Config(
                "PostgresPoolOptions.acquire_timeout must be > 0".to_string(),
            ));
        }
        if self.reset_timeout.is_zero() {
            return Err(PostgresError::Config(
                "PostgresPoolOptions.reset_timeout must be > 0".to_string(),
            ));
        }
        if self.close_timeout.is_zero() {
            return Err(PostgresError::Config(
                "PostgresPoolOptions.close_timeout must be > 0".to_string(),
            ));
        }
        if let Some(idle) = self.max_idle_lifetime
            && idle.is_zero()
        {
            return Err(PostgresError::Config(
                "PostgresPoolOptions.max_idle_lifetime must be > 0 when set".to_string(),
            ));
        }
        if let Some(lt) = self.max_lifetime
            && lt.is_zero()
        {
            return Err(PostgresError::Config(
                "PostgresPoolOptions.max_lifetime must be > 0 when set".to_string(),
            ));
        }
        Ok(())
    }
}

/// Instantaneous capacity and lifecycle counters for a [`PostgresPool`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoolStats {
    /// Physical sockets currently dialing or authenticating.
    pub connecting: usize,
    /// Authenticated sockets sitting idle in the pool queue.
    pub idle: usize,
    /// Leases currently checked out to callers.
    pub borrowed: usize,
    /// Returned leases currently executing bounded reset (`ROLLBACK` / `DISCARD ALL`).
    pub resetting: usize,
    /// Cumulative count of sockets permanently closed and retired.
    pub retired: u64,
}

/// Opaque handle to an event-loop socket reader registered for a pooled connection.
///
/// Callers must detach via [`LoopReaderSlot::detach_async`] outside any pool lock before
/// closing or reusing the underlying socket on Tokio.
pub(crate) trait LoopReaderSlot: std::any::Any + Send + Sync + std::fmt::Debug {
    #[cfg(all(unix, feature = "pyo3"))]
    fn as_any(&self) -> &dyn std::any::Any;

    /// Schedule detaching this reader from its Python event loop and return a oneshot receiver
    /// that completes once `remove_reader(fd)` has run (or `None` if already detached or closed).
    fn detach_async(&self) -> Option<tokio::sync::oneshot::Receiver<()>>;
}

async fn detach_reader_slot(slot: Option<Box<dyn LoopReaderSlot>>) {
    if let Some(reader) = slot {
        if let Some(rx) = reader.detach_async() {
            let _ = rx.await;
        }
        drop(reader);
    }
}

#[derive(Debug)]
struct IdleEntry {
    conn: PostgresConnection,
    created_at: Instant,
    idle_since: Instant,
    loop_reader: Option<Box<dyn LoopReaderSlot>>,
}

#[derive(Debug)]
struct PoolInner {
    connecting: usize,
    idle: VecDeque<IdleEntry>,
    borrowed: usize,
    resetting: usize,
    retired: u64,
    next_generation: u64,
    closed: bool,
    retire_all_borrowed: bool,
}

impl PoolInner {
    fn active_slots(&self) -> usize {
        self.connecting + self.idle.len() + self.borrowed + self.resetting
    }

    fn stats(&self) -> PoolStats {
        PoolStats {
            connecting: self.connecting,
            idle: self.idle.len(),
            borrowed: self.borrowed,
            resetting: self.resetting,
            retired: self.retired,
        }
    }
}

/// Concrete physical PostgreSQL connection pool owning authenticated [`PostgresConnection`] sockets.
pub struct PostgresPool {
    config: PostgresConfig,
    options: PostgresPoolOptions,
    cloud_connector: Arc<CloudConnector>,
    token_provider: ScopedTokenProvider,
    clock: Arc<dyn Clock>,
    inner: Mutex<PoolInner>,
    slot_notify: Notify,
    drain_notify: Notify,
    warmup_started: AtomicBool,
}

impl std::fmt::Debug for PostgresPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresPool")
            .field("config", &self.config)
            .field("options", &self.options)
            .field("stats", &self.stats())
            .finish()
    }
}

impl PostgresPool {
    fn lock_inner(&self) -> MutexGuard<'_, PoolInner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Validate configuration and construct a [`PostgresPool`] with zero network or credential I/O.
    pub fn new(
        config: PostgresConfig,
        options: PostgresPoolOptions,
    ) -> Result<Arc<Self>, PostgresError> {
        Self::with_clock(config, options, Arc::new(SystemClock))
    }

    /// Validate configuration and construct a [`PostgresPool`] with an injected [`Clock`].
    pub fn with_clock(
        mut config: PostgresConfig,
        options: PostgresPoolOptions,
        clock: Arc<dyn Clock>,
    ) -> Result<Arc<Self>, PostgresError> {
        options.validate()?;
        config.pooler_mode = options.pooler_mode;
        config.protocol_level_pooler_cache = options.protocol_level_pooler_cache;
        config.statement_cache_size = options.statement_cache_size;

        let cloud_connector = Arc::new(CloudConnector::with_clock(Arc::clone(&clock)));
        let token_provider = ScopedTokenProvider::new(
            Some(config.cloud_auth_options.clone()),
            (!config.iam_auth_options.is_empty()).then(|| config.iam_auth_options.clone()),
            Arc::clone(&clock),
        );

        Ok(Arc::new(Self {
            config,
            options,
            cloud_connector,
            token_provider,
            clock,
            inner: Mutex::new(PoolInner {
                connecting: 0,
                idle: VecDeque::new(),
                borrowed: 0,
                resetting: 0,
                retired: 0,
                next_generation: 0,
                closed: false,
                retire_all_borrowed: false,
            }),
            slot_notify: Notify::new(),
            drain_notify: Notify::new(),
            warmup_started: AtomicBool::new(false),
        }))
    }

    /// Borrow the pool's canonical [`PostgresConfig`].
    pub const fn config(&self) -> &PostgresConfig {
        &self.config
    }

    pub(crate) const fn cloud_connector(&self) -> &Arc<CloudConnector> {
        &self.cloud_connector
    }

    /// Borrow the pool's validated [`PostgresPoolOptions`].
    pub const fn options(&self) -> &PostgresPoolOptions {
        &self.options
    }

    /// Return a snapshot of current [`PoolStats`].
    pub fn stats(&self) -> PoolStats {
        let guard = self.lock_inner();
        guard.stats()
    }

    /// Return `true` if the pool has been closed or is draining.
    pub fn is_closed(&self) -> bool {
        let guard = self.lock_inner();
        guard.closed
    }

    /// Compare candidate `config` and preparation policy against this pool's canonical configuration without I/O.
    pub fn validate_configuration(
        &self,
        config: &PostgresConfig,
        options: &PostgresPoolOptions,
    ) -> Result<(), PostgresError> {
        let mut candidate = config.clone();
        candidate.pooler_mode = options.pooler_mode;
        candidate.protocol_level_pooler_cache = options.protocol_level_pooler_cache;
        candidate.statement_cache_size = options.statement_cache_size;

        if self.config != candidate {
            return Err(PostgresError::Interface(
                "candidate PostgreSQL connection or preparation configuration does not match existing PostgresPool"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Synchronously pop a recently-used idle [`PooledConnection`] without entering Tokio.
    ///
    /// Returns `Ok(None)` when no fresh idle connection is available so the caller can fall back
    /// to [`PostgresPool::acquire`].
    #[cfg(all(unix, feature = "pyo3"))]
    pub(crate) fn try_acquire_idle(
        self: &Arc<Self>,
    ) -> Result<Option<PooledConnection>, PostgresError> {
        let mut expired_to_close: Vec<IdleEntry> = Vec::new();
        let mut acquired_idle: Option<IdleEntry> = None;
        {
            let mut guard = self.lock_inner();
            if guard.closed {
                return Err(PostgresError::Interface(
                    "cannot acquire connection from a closed PostgresPool".to_string(),
                ));
            }
            let now = Instant::now();
            while let Some(entry) = guard.idle.pop_back() {
                let lifetime_expired = self
                    .options
                    .max_lifetime
                    .is_some_and(|max_lt| now.duration_since(entry.created_at) >= max_lt);
                let idle_expired = self
                    .options
                    .max_idle_lifetime
                    .is_some_and(|max_idle| now.duration_since(entry.idle_since) >= max_idle);
                if lifetime_expired || idle_expired || entry.conn.is_closed() {
                    guard.retired += 1;
                    expired_to_close.push(entry);
                    continue;
                }
                let recently_used = now.duration_since(entry.idle_since) < Duration::from_secs(1);
                if !recently_used {
                    guard.idle.push_back(entry);
                    break;
                }
                guard.borrowed += 1;
                acquired_idle = Some(entry);
                break;
            }
        }
        for mut stale in expired_to_close {
            vertebra_db::runtime::db_runtime_handle().spawn(async move {
                detach_reader_slot(stale.loop_reader.take()).await;
                let _ = stale.conn.close().await;
            });
        }
        Ok(acquired_idle.map(|entry| PooledConnection {
            pool: Arc::clone(self),
            conn: Some(entry.conn),
            created_at: entry.created_at,
            retire: false,
            loop_reader: entry.loop_reader,
        }))
    }

    /// Acquire a physical [`PooledConnection`] lease within `options.acquire_timeout`.
    pub async fn acquire(self: &Arc<Self>) -> Result<PooledConnection, PostgresError> {
        let acquire_deadline = Instant::now() + self.options.acquire_timeout;
        let is_first_acquire = self
            .warmup_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();

        let lease = self.acquire_single(acquire_deadline).await?;

        if is_first_acquire && self.options.min_size > 1 {
            self.warm_to_min_size(acquire_deadline).await;
        }

        Ok(lease)
    }
}

pub(crate) fn is_lease_clean_idle(lease: &PooledConnection, had_ambient: bool) -> bool {
    !had_ambient
        && !lease.is_closed()
        && lease.exchange_state == ExchangeState::Idle
        && lease.transaction_status == crate::session::TransactionStatus::Idle
        && lease.open_portals.is_empty()
}

pub(crate) async fn return_untouched_oneshot_lease(lease: PooledConnection, had_ambient: bool) {
    if is_lease_clean_idle(&lease, had_ambient) {
        lease.return_clean();
    } else {
        let mut lease = lease;
        lease.mark_retire();
        let _ = lease.release().await;
    }
}

#[derive(Debug, Default)]
struct CancelDoneSignal {
    done: AtomicBool,
    notify: Notify,
}

#[derive(Debug, Default)]
struct OneshotCancelState {
    handle: Option<crate::session::PostgresCancelHandle>,
    on_wire: bool,
    cancelled: bool,
    cancel_dispatched: bool,
}

/// Cooperative cancellation token for pooled one-shot queries.
#[derive(Debug, Default)]
pub struct OneshotCancelToken {
    state: Mutex<OneshotCancelState>,
    cancelled: AtomicBool,
    notify: Notify,
    done: Arc<CancelDoneSignal>,
}

impl OneshotCancelToken {
    /// Create a new uncancelled pooled one-shot cancellation token.
    pub fn new() -> Self {
        Self::default()
    }

    /// Return `true` once cancellation has been requested on this token.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub(crate) fn register_handle(&self, handle: crate::session::PostgresCancelHandle) -> bool {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.cancelled || self.cancelled.load(Ordering::Acquire) {
            return false;
        }
        guard.handle = Some(handle);
        guard.on_wire = false;
        true
    }

    pub(crate) fn mark_on_wire(&self) -> bool {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.cancelled || self.cancelled.load(Ordering::Acquire) {
            return false;
        }
        guard.on_wire = true;
        true
    }

    pub(crate) fn clear(&self) {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        guard.handle = None;
        guard.on_wire = false;
    }

    pub(crate) fn cancel_dispatched(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .cancel_dispatched
    }

    pub(crate) fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    /// Request cancellation, spawning an out-of-band `CancelRequest` if frames have reached the wire.
    pub fn cancel(&self) {
        let handle = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            self.cancelled.store(true, Ordering::Release);
            guard.cancelled = true;
            if guard.on_wire && !guard.cancel_dispatched {
                guard.cancel_dispatched = true;
                self.done.done.store(false, Ordering::Release);
                guard.handle.take()
            } else {
                None
            }
        };
        self.notify.notify_waiters();
        if let Some(handle) = handle {
            let done = Arc::clone(&self.done);
            let task = async move {
                let _ = handle.cancel_with_disposition().await;
                done.done.store(true, Ordering::Release);
                done.notify.notify_waiters();
            };
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                rt.spawn(task);
            } else {
                vertebra_db::runtime::db_runtime_handle().spawn(task);
            }
        }
    }

    pub(crate) async fn wait_cancel_dispatched(&self, deadline: Instant) -> bool {
        if !self.cancel_dispatched() {
            return true;
        }
        let notified = self.done.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.done.done.load(Ordering::Acquire) {
            return true;
        }
        tokio::time::timeout_at(deadline, notified).await.is_ok()
    }
}

impl PostgresPool {
    /// Execute a single extended query directly on a pooled connection, returning it straight to
    /// the idle queue without `DISCARD ALL` when it completes cleanly in `Idle` state with a
    /// non-session-mutating command tag.
    pub async fn query_oneshot(
        self: &Arc<Self>,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
        budget: crate::session::CommandBudget,
    ) -> Result<crate::result::QueryResult, PostgresError> {
        self.query_oneshot_cancellable(sql, parameters, parameter_oids, budget, None)
            .await?
            .ok_or_else(|| {
                PostgresError::Interface(
                    "pooled oneshot query was cancelled before wire submission".to_string(),
                )
            })
    }

    /// Execute a single extended query directly on a pooled connection with cooperative out-of-band
    /// cancellation (`CancelRequest`) and bounded `ReadyForQuery` drain without retiring healthy sockets.
    pub async fn query_oneshot_cancellable(
        self: &Arc<Self>,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
        budget: crate::session::CommandBudget,
        cancel_token: Option<&OneshotCancelToken>,
    ) -> Result<Option<crate::result::QueryResult>, PostgresError> {
        if cancel_token.is_some_and(OneshotCancelToken::is_cancelled) {
            return Ok(None);
        }
        let mut lease = self.acquire().await?;
        let had_ambient = lease.transaction_status != crate::session::TransactionStatus::Idle
            || !lease.open_portals.is_empty()
            || !lease.notifications.is_empty();
        let initial_params_len = lease.parameters.len();
        let initial_params_hash = hash_parameters(&lease.parameters);
        if let Some(token) = cancel_token
            && !token.register_handle(lease.postgres_cancel_handle())
        {
            return_untouched_oneshot_lease(lease, had_ambient).await;
            return Ok(None);
        }

        let reset_timeout = self.options.reset_timeout;
        let (res, timed_out, wire_started, write_uncertain) = {
            let mut dl_guard = lease.enter_session_command_deadline(budget.deadline());
            let res = dl_guard
                .query_cancellable(
                    sql,
                    parameters,
                    parameter_oids,
                    cancel_token.map(|token| (token, reset_timeout)),
                )
                .await;
            (
                res,
                dl_guard.timed_out(),
                dl_guard.wire_started(),
                dl_guard.write_uncertain(),
            )
        };
        let cancel_dispatched = if let Some(token) = cancel_token {
            token.clear();
            token.cancel_dispatched()
        } else {
            false
        };

        match res {
            Ok(None) => {
                lease.last_query_clean_oneshot_sql = None;
                return_untouched_oneshot_lease(lease, had_ambient).await;
                Ok(None)
            }
            Ok(Some(query_result)) => {
                let cached_clean_sql = lease.last_query_clean_oneshot_sql.take();
                if cancel_dispatched {
                    let wait_ok = match cancel_token {
                        Some(token) => {
                            token
                                .wait_cancel_dispatched(Instant::now() + reset_timeout)
                                .await
                        }
                        None => true,
                    };
                    if wait_ok && is_lease_clean_idle(&lease, had_ambient) {
                        lease.reset_standalone_cancel_for_reuse();
                    } else {
                        lease.mark_retire();
                    }
                    let _ = lease.release().await;
                    return Ok(Some(query_result));
                }
                let parameter_status_unchanged = lease.parameters.len() == initial_params_len
                    && hash_parameters(&lease.parameters) == initial_params_hash;
                let clean_sql = cached_clean_sql.unwrap_or_else(|| is_clean_oneshot_sql(sql));
                let is_clean = !timed_out
                    && is_lease_clean_idle(&lease, had_ambient)
                    && lease.notifications.is_empty()
                    && parameter_status_unchanged
                    && clean_sql
                    && is_clean_oneshot_tag(&query_result.command_tag);
                if is_clean {
                    lease.return_clean();
                } else {
                    if timed_out || lease.is_closed() {
                        lease.mark_retire();
                    }
                    let _ = lease.release().await;
                }
                Ok(Some(query_result))
            }
            Err(err) => {
                lease.last_query_clean_oneshot_sql = None;
                if write_uncertain {
                    lease.mark_retire();
                    let _ = lease.release().await;
                    return Err(err);
                }
                if timed_out {
                    if cancel_dispatched {
                        if let Some(token) = cancel_token {
                            let _ = token
                                .wait_cancel_dispatched(Instant::now() + reset_timeout)
                                .await;
                        }
                        lease.mark_retire();
                        let _ = lease.release().await;
                        return Err(err);
                    }
                    if !wire_started {
                        return_untouched_oneshot_lease(lease, had_ambient).await;
                        return Err(err);
                    }
                    let reset_deadline = Instant::now() + reset_timeout;
                    let cancel_handle = lease.postgres_cancel_handle();
                    let _ = cancel_handle.cancel_until(reset_deadline).await;
                    let drained = if !lease.is_closed()
                        && (lease.exchange_state != ExchangeState::Idle
                            || lease.in_standalone_exchange())
                    {
                        lease
                            .drain_to_ready_for_query_until(Some(reset_deadline))
                            .await
                            .is_ok()
                    } else {
                        !lease.is_closed()
                    };
                    if drained && is_lease_clean_idle(&lease, had_ambient) {
                        lease.reset_standalone_cancel_for_reuse();
                    } else {
                        lease.mark_retire();
                    }
                    let _ = lease.release().await;
                    return Err(err);
                }

                let cancel_wait_ok = if cancel_dispatched {
                    match cancel_token {
                        Some(token) => {
                            token
                                .wait_cancel_dispatched(Instant::now() + reset_timeout)
                                .await
                        }
                        None => true,
                    }
                } else {
                    true
                };
                if cancel_wait_ok && is_lease_clean_idle(&lease, had_ambient) {
                    if cancel_dispatched {
                        lease.reset_standalone_cancel_for_reuse();
                    }
                } else {
                    lease.mark_retire();
                }
                let _ = lease.release().await;
                Err(err)
            }
        }
    }

    async fn warm_to_min_size(self: &Arc<Self>, deadline: Instant) {
        let mut handles = Vec::new();
        loop {
            let gen_opt = {
                let mut guard = self.lock_inner();
                if guard.closed
                    || guard.active_slots() >= self.options.min_size
                    || guard.active_slots() >= self.options.max_size
                {
                    None
                } else {
                    guard.connecting += 1;
                    guard.next_generation = guard.next_generation.saturating_add(1);
                    Some(guard.next_generation)
                }
            };
            let Some(generation) = gen_opt else {
                break;
            };
            let pool = Arc::clone(self);
            handles.push(tokio::spawn(async move {
                let mut slot_guard = ConnectingSlotGuard::new(Arc::clone(&pool));
                let dial_deadline = deadline.min(Instant::now() + pool.config.connect_timeout);
                if let Ok(conn) = establish_postgres_connection(
                    &pool.config,
                    &pool.cloud_connector,
                    &pool.token_provider,
                    pool.clock.as_ref(),
                    generation,
                    dial_deadline,
                )
                .await
                {
                    let now = Instant::now();
                    let mut to_close: Option<PostgresConnection> = None;
                    {
                        let mut guard = pool.lock_inner();
                        slot_guard.disarm();
                        guard.connecting = guard.connecting.saturating_sub(1);
                        if guard.closed || guard.retire_all_borrowed {
                            guard.retired += 1;
                            to_close = Some(conn);
                        } else {
                            guard.idle.push_back(IdleEntry {
                                conn,
                                created_at: now,
                                idle_since: now,
                                loop_reader: None,
                            });
                        }
                    }
                    if let Some(mut c) = to_close {
                        let _ = c.close().await;
                        pool.drain_notify.notify_waiters();
                    } else {
                        pool.slot_notify.notify_one();
                    }
                }
            }));
        }
        for h in handles {
            let _ = h.await;
        }
    }

    async fn acquire_single(
        self: &Arc<Self>,
        acquire_deadline: Instant,
    ) -> Result<PooledConnection, PostgresError> {
        let mut first_attempt = true;
        loop {
            let mut expired_to_close: Vec<IdleEntry> = Vec::new();
            let mut dial_generation: Option<u64> = None;
            let mut acquired_idle: Option<IdleEntry> = None;

            if first_attempt {
                first_attempt = false;
                {
                    let mut guard = self.lock_inner();
                    if guard.closed {
                        return Err(PostgresError::Interface(
                            "cannot acquire connection from a closed PostgresPool".to_string(),
                        ));
                    }
                    let now = Instant::now();
                    while let Some(mut entry) = guard.idle.pop_back() {
                        let lifetime_expired = self
                            .options
                            .max_lifetime
                            .is_some_and(|max_lt| now.duration_since(entry.created_at) >= max_lt);
                        let idle_expired = self.options.max_idle_lifetime.is_some_and(|max_idle| {
                            now.duration_since(entry.idle_since) >= max_idle
                        });
                        let recently_used =
                            now.duration_since(entry.idle_since) < Duration::from_secs(1);
                        let broken = entry.conn.is_closed()
                            || (!recently_used && !check_connection_idle_alive(&mut entry.conn));

                        if lifetime_expired || idle_expired || broken {
                            guard.retired += 1;
                            expired_to_close.push(entry);
                            continue;
                        }

                        guard.borrowed += 1;
                        acquired_idle = Some(entry);
                        break;
                    }
                }
                for mut stale in expired_to_close.drain(..) {
                    tokio::spawn(async move {
                        detach_reader_slot(stale.loop_reader.take()).await;
                        let _ = stale.conn.close().await;
                    });
                }
                if let Some(mut entry) = acquired_idle {
                    detach_reader_slot(entry.loop_reader.take()).await;
                    return Ok(PooledConnection {
                        pool: Arc::clone(self),
                        conn: Some(entry.conn),
                        created_at: entry.created_at,
                        retire: false,
                        loop_reader: None,
                    });
                }
            }

            let notified = self.slot_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            {
                let mut guard = self.lock_inner();
                if guard.closed {
                    return Err(PostgresError::Interface(
                        "cannot acquire connection from a closed PostgresPool".to_string(),
                    ));
                }

                let now = Instant::now();
                while let Some(mut entry) = guard.idle.pop_back() {
                    let lifetime_expired = self
                        .options
                        .max_lifetime
                        .is_some_and(|max_lt| now.duration_since(entry.created_at) >= max_lt);
                    let idle_expired = self
                        .options
                        .max_idle_lifetime
                        .is_some_and(|max_idle| now.duration_since(entry.idle_since) >= max_idle);
                    let recently_used =
                        now.duration_since(entry.idle_since) < Duration::from_secs(1);
                    let broken = entry.conn.is_closed()
                        || (!recently_used && !check_connection_idle_alive(&mut entry.conn));

                    if lifetime_expired || idle_expired || broken {
                        guard.retired += 1;
                        expired_to_close.push(entry);
                        continue;
                    }

                    guard.borrowed += 1;
                    acquired_idle = Some(entry);
                    break;
                }

                if acquired_idle.is_none() && guard.active_slots() < self.options.max_size {
                    guard.connecting += 1;
                    guard.next_generation = guard.next_generation.saturating_add(1);
                    dial_generation = Some(guard.next_generation);
                }
            }

            for mut stale in expired_to_close {
                tokio::spawn(async move {
                    detach_reader_slot(stale.loop_reader.take()).await;
                    let _ = stale.conn.close().await;
                });
            }

            if let Some(mut entry) = acquired_idle {
                detach_reader_slot(entry.loop_reader.take()).await;
                return Ok(PooledConnection {
                    pool: Arc::clone(self),
                    conn: Some(entry.conn),
                    created_at: entry.created_at,
                    retire: false,
                    loop_reader: None,
                });
            }

            if let Some(generation) = dial_generation {
                let mut slot_guard = ConnectingSlotGuard::new(Arc::clone(self));
                let now = Instant::now();
                if now >= acquire_deadline {
                    return Err(PostgresError::PoolExhausted(format!(
                        "PostgresPool acquire_timeout ({:?}) exceeded before connection setup",
                        self.options.acquire_timeout
                    )));
                }
                let remaining_acquire = acquire_deadline.duration_since(now);
                let timed_out_by_acquire = remaining_acquire < self.config.connect_timeout;
                let dial_deadline = acquire_deadline.min(now + self.config.connect_timeout);

                match establish_postgres_connection(
                    &self.config,
                    &self.cloud_connector,
                    &self.token_provider,
                    self.clock.as_ref(),
                    generation,
                    dial_deadline,
                )
                .await
                {
                    Ok(mut conn) => {
                        let created_at = Instant::now();
                        let mut closed_while_dialing = false;
                        {
                            let mut guard = self.lock_inner();
                            slot_guard.disarm();
                            guard.connecting = guard.connecting.saturating_sub(1);
                            if guard.closed {
                                guard.retired += 1;
                                closed_while_dialing = true;
                            } else {
                                guard.borrowed += 1;
                            }
                        }
                        if closed_while_dialing {
                            let _ = conn.close().await;
                            self.drain_notify.notify_waiters();
                            return Err(PostgresError::Interface(
                                "PostgresPool was closed while establishing connection".to_string(),
                            ));
                        }
                        return Ok(PooledConnection {
                            pool: Arc::clone(self),
                            conn: Some(conn),
                            created_at,
                            retire: false,
                            loop_reader: None,
                        });
                    }
                    Err(err) => {
                        if timed_out_by_acquire && Instant::now() >= acquire_deadline {
                            return Err(PostgresError::PoolExhausted(format!(
                                "PostgresPool acquire_timeout ({:?}) exceeded during connection setup: {err}",
                                self.options.acquire_timeout
                            )));
                        }
                        return Err(err);
                    }
                }
            }

            if Instant::now() >= acquire_deadline {
                return Err(PostgresError::PoolExhausted(format!(
                    "timed out after {:?} waiting for an available connection from PostgresPool (max_size={})",
                    self.options.acquire_timeout, self.options.max_size
                )));
            }

            if tokio::time::timeout_at(acquire_deadline, notified)
                .await
                .is_err()
            {
                return Err(PostgresError::PoolExhausted(format!(
                    "timed out after {:?} waiting for an available connection from PostgresPool (max_size={})",
                    self.options.acquire_timeout, self.options.max_size
                )));
            }
        }
    }

    /// Close the pool, rejecting new acquisitions, closing idle sockets, and awaiting active leases up to `deadline`.
    pub async fn close(&self, deadline: Duration) -> Result<(), PostgresError> {
        let close_deadline = Instant::now() + deadline;
        let drained_idle: Vec<IdleEntry> = {
            let mut guard = self.lock_inner();
            guard.closed = true;
            let count = guard.idle.len() as u64;
            guard.retired += count;
            guard.idle.drain(..).collect()
        };
        self.slot_notify.notify_waiters();

        for mut entry in drained_idle {
            let _ = tokio::time::timeout_at(
                close_deadline,
                detach_reader_slot(entry.loop_reader.take()),
            )
            .await;
            let _ = tokio::time::timeout_at(close_deadline, entry.conn.close()).await;
        }

        loop {
            let notified = self.drain_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let extra_idle: Vec<IdleEntry> = {
                let mut guard = self.lock_inner();
                let count = guard.idle.len() as u64;
                guard.retired += count;
                let extra: Vec<IdleEntry> = guard.idle.drain(..).collect();
                if extra.is_empty()
                    && guard.connecting == 0
                    && guard.borrowed == 0
                    && guard.resetting == 0
                {
                    return Ok(());
                }
                extra
            };

            for mut entry in extra_idle {
                let _ = tokio::time::timeout_at(
                    close_deadline,
                    detach_reader_slot(entry.loop_reader.take()),
                )
                .await;
                let _ = tokio::time::timeout_at(close_deadline, entry.conn.close()).await;
            }

            if Instant::now() >= close_deadline
                || tokio::time::timeout_at(close_deadline, notified)
                    .await
                    .is_err()
            {
                let mut guard = self.lock_inner();
                if guard.connecting == 0 && guard.borrowed == 0 && guard.resetting == 0 {
                    return Ok(());
                }
                guard.retire_all_borrowed = true;
                return Err(PostgresError::Operational(format!(
                    "PostgresPool::close timed out after {deadline:?} waiting for active leases to drain"
                )));
            }
        }
    }

    pub(crate) async fn reset_and_return_slot(
        self: &Arc<Self>,
        mut conn: PostgresConnection,
        created_at: Instant,
        force_retire: bool,
    ) -> Result<(), PostgresError> {
        let mut reset_guard = ResettingSlotGuard::new(Arc::clone(self));

        let lifetime_expired = self
            .options
            .max_lifetime
            .is_some_and(|max_lt| Instant::now().duration_since(created_at) >= max_lt);
        let pool_closing = {
            let guard = self.lock_inner();
            guard.closed || guard.retire_all_borrowed
        };

        if force_retire
            || lifetime_expired
            || pool_closing
            || conn.is_closed()
            || conn.exchange_state == ExchangeState::CopyActive
        {
            let _ = tokio::time::timeout(self.options.reset_timeout, conn.close()).await;
            return Ok(());
        }

        let reset_deadline = Instant::now() + self.options.reset_timeout;
        let reset_outcome =
            tokio::time::timeout_at(reset_deadline, async { conn.reset_for_pool_return().await })
                .await;

        match reset_outcome {
            Ok(Ok(())) if !conn.is_closed() && check_connection_idle_alive(&mut conn) => {
                let mut to_close: Option<PostgresConnection> = None;
                {
                    let mut guard = self.lock_inner();
                    reset_guard.disarm();
                    guard.resetting = guard.resetting.saturating_sub(1);
                    if guard.closed || guard.retire_all_borrowed {
                        guard.retired += 1;
                        to_close = Some(conn);
                    } else {
                        guard.idle.push_back(IdleEntry {
                            conn,
                            created_at,
                            idle_since: Instant::now(),
                            loop_reader: None,
                        });
                    }
                }
                if let Some(mut c) = to_close {
                    let _ = tokio::time::timeout(self.options.reset_timeout, c.close()).await;
                    self.drain_notify.notify_waiters();
                } else {
                    self.slot_notify.notify_one();
                    self.drain_notify.notify_waiters();
                }
                Ok(())
            }
            Ok(Err(err)) => {
                let _ = tokio::time::timeout(Duration::from_millis(200), conn.close()).await;
                Err(err)
            }
            Ok(Ok(())) => {
                let _ = tokio::time::timeout(Duration::from_millis(200), conn.close()).await;
                Err(PostgresError::Transport(
                    "connection closed by peer during pool reset".to_string(),
                ))
            }
            Err(_) => {
                let _ = tokio::time::timeout(Duration::from_millis(100), conn.close()).await;
                Err(PostgresError::Operational(format!(
                    "pooled connection reset timed out after {:?}",
                    self.options.reset_timeout
                )))
            }
        }
    }
}

struct ConnectingSlotGuard {
    pool: Option<Arc<PostgresPool>>,
}

impl ConnectingSlotGuard {
    fn new(pool: Arc<PostgresPool>) -> Self {
        Self { pool: Some(pool) }
    }

    fn disarm(&mut self) {
        self.pool = None;
    }
}

impl Drop for ConnectingSlotGuard {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.take() {
            {
                let mut guard = pool.lock_inner();
                guard.connecting = guard.connecting.saturating_sub(1);
            }
            pool.slot_notify.notify_one();
            pool.drain_notify.notify_waiters();
        }
    }
}

struct ResettingSlotGuard {
    pool: Option<Arc<PostgresPool>>,
}

impl ResettingSlotGuard {
    fn new(pool: Arc<PostgresPool>) -> Self {
        Self { pool: Some(pool) }
    }

    fn disarm(&mut self) {
        self.pool = None;
    }
}

impl Drop for ResettingSlotGuard {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.take() {
            {
                let mut guard = pool.lock_inner();
                guard.resetting = guard.resetting.saturating_sub(1);
                guard.retired += 1;
            }
            pool.slot_notify.notify_one();
            pool.drain_notify.notify_waiters();
        }
    }
}

/// Checked-out physical connection lease from a [`PostgresPool`].
#[derive(Debug)]
pub struct PooledConnection {
    pool: Arc<PostgresPool>,
    conn: Option<PostgresConnection>,
    created_at: Instant,
    retire: bool,
    loop_reader: Option<Box<dyn LoopReaderSlot>>,
}

impl PooledConnection {
    /// Borrow the optional event-loop reader slot attached to this pooled connection.
    #[cfg(all(unix, feature = "pyo3"))]
    pub(crate) fn loop_reader(&self) -> Option<&dyn LoopReaderSlot> {
        self.loop_reader.as_deref()
    }

    /// Take the optional event-loop reader slot off this pooled connection.
    #[cfg(all(unix, feature = "pyo3"))]
    pub(crate) fn take_loop_reader(&mut self) -> Option<Box<dyn LoopReaderSlot>> {
        self.loop_reader.take()
    }

    /// Attach an event-loop reader slot to this pooled connection (detaching any previous one).
    #[cfg(all(unix, feature = "pyo3"))]
    pub(crate) fn set_loop_reader(&mut self, slot: Box<dyn LoopReaderSlot>) {
        self.loop_reader = Some(slot);
    }

    /// Mark this lease to close and retire on return rather than re-entering the idle queue.
    pub fn mark_retire(&mut self) {
        self.retire = true;
    }

    /// Return `true` if this lease has been marked for retirement.
    pub const fn will_retire(&self) -> bool {
        self.retire
    }

    /// Borrow the owning [`PostgresPool`].
    pub const fn pool(&self) -> &Arc<PostgresPool> {
        &self.pool
    }

    /// Explicitly reset and return this lease to the pool under `options.reset_timeout`.
    pub async fn release(mut self) -> Result<(), PostgresError> {
        let loop_reader = self.loop_reader.take();
        let Some(conn) = self.conn.take() else {
            detach_reader_slot(loop_reader).await;
            return Ok(());
        };
        let pool = Arc::clone(&self.pool);
        let created_at = self.created_at;
        let retire = self.retire;
        {
            let mut guard = pool.lock_inner();
            guard.borrowed = guard.borrowed.saturating_sub(1);
            guard.resetting += 1;
        }
        detach_reader_slot(loop_reader).await;
        pool.reset_and_return_slot(conn, created_at, retire).await
    }

    /// Return a verified-clean `Idle` connection straight to the idle queue without `DISCARD ALL`.
    pub(crate) fn return_clean(mut self) {
        let Some(conn) = self.conn.take() else {
            drop(self.loop_reader.take());
            return;
        };
        let loop_reader = self.loop_reader.take();
        let pool = Arc::clone(&self.pool);
        let created_at = self.created_at;
        let now = Instant::now();
        let lifetime_expired = pool
            .options
            .max_lifetime
            .is_some_and(|max_lt| now.duration_since(created_at) >= max_lt);
        let mut to_close: Option<(PostgresConnection, Option<Box<dyn LoopReaderSlot>>)> = None;
        {
            let mut guard = pool.lock_inner();
            guard.borrowed = guard.borrowed.saturating_sub(1);
            if guard.closed || guard.retire_all_borrowed || lifetime_expired || self.retire {
                guard.retired += 1;
                to_close = Some((conn, loop_reader));
            } else {
                guard.idle.push_back(IdleEntry {
                    conn,
                    created_at,
                    idle_since: now,
                    loop_reader,
                });
            }
        }
        if let Some((mut c, reader)) = to_close {
            let close_timeout = pool.options.reset_timeout;
            let pool_for_close = Arc::clone(&pool);
            let task = async move {
                let _ = tokio::time::timeout(close_timeout, detach_reader_slot(reader)).await;
                let _ = tokio::time::timeout(close_timeout, c.close()).await;
                pool_for_close.drain_notify.notify_waiters();
            };
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(task);
            } else {
                vertebra_db::runtime::db_runtime_handle().spawn(task);
            }
        } else {
            pool.slot_notify.notify_one();
            pool.drain_notify.notify_waiters();
        }
    }
}

impl Deref for PooledConnection {
    type Target = PostgresConnection;

    fn deref(&self) -> &Self::Target {
        self.conn
            .as_ref()
            .expect("PooledConnection dereferenced after release")
    }
}

impl DerefMut for PooledConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn
            .as_mut()
            .expect("PooledConnection dereferenced after release")
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        let loop_reader = self.loop_reader.take();
        let Some(conn) = self.conn.take() else {
            drop(loop_reader);
            return;
        };
        let pool = Arc::clone(&self.pool);
        let created_at = self.created_at;
        let retire = self.retire;
        {
            let mut guard = pool.lock_inner();
            guard.borrowed = guard.borrowed.saturating_sub(1);
            guard.resetting += 1;
        }
        let task = async move {
            detach_reader_slot(loop_reader).await;
            let _ = pool.reset_and_return_slot(conn, created_at, retire).await;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(task);
        } else {
            vertebra_db::runtime::db_runtime_handle().spawn(task);
        }
    }
}

fn hash_parameters(params: &std::collections::BTreeMap<String, String>) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    params.hash(&mut hasher);
    hasher.finish()
}

fn contains_ascii_icase(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return true;
    }
    haystack
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80
}

fn skip_sql_space_and_comments(bytes: &[u8], mut idx: usize) -> usize {
    let len = bytes.len();
    while idx < len {
        if bytes[idx].is_ascii_whitespace() {
            idx += 1;
            continue;
        }
        if idx + 1 < len && bytes[idx] == b'-' && bytes[idx + 1] == b'-' {
            idx += 2;
            while idx < len && bytes[idx] != b'\n' {
                idx += 1;
            }
            continue;
        }
        if idx + 1 < len && bytes[idx] == b'/' && bytes[idx + 1] == b'*' {
            idx += 2;
            let mut depth = 1usize;
            while idx < len && depth > 0 {
                if idx + 1 < len && bytes[idx] == b'/' && bytes[idx + 1] == b'*' {
                    depth += 1;
                    idx += 2;
                } else if idx + 1 < len && bytes[idx] == b'*' && bytes[idx + 1] == b'/' {
                    depth -= 1;
                    idx += 2;
                } else {
                    idx += 1;
                }
            }
            continue;
        }
        break;
    }
    idx
}

fn dollar_quote_tag_end(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start).copied() != Some(b'$') {
        return None;
    }
    let mut idx = start + 1;
    if idx < bytes.len() && bytes[idx] == b'$' {
        return Some(idx + 1);
    }
    let first = bytes.get(idx).copied()?;
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return None;
    }
    idx += 1;
    while idx < bytes.len() {
        let b = bytes[idx];
        if b == b'$' {
            return Some(idx + 1);
        }
        if !(b.is_ascii_alphanumeric() || b == b'_') {
            return None;
        }
        idx += 1;
    }
    None
}

fn skip_quoted_or_comment(bytes: &[u8], idx: usize) -> Option<usize> {
    let len = bytes.len();
    if idx >= len {
        return None;
    }
    if idx + 1 < len
        && ((bytes[idx] == b'-' && bytes[idx + 1] == b'-')
            || (bytes[idx] == b'/' && bytes[idx + 1] == b'*'))
    {
        return Some(skip_sql_space_and_comments(bytes, idx));
    }
    if bytes[idx] == b'\'' {
        let backslash_escape = idx > 0
            && (bytes[idx - 1] == b'e' || bytes[idx - 1] == b'E')
            && (idx == 1 || !is_ident_byte(bytes[idx - 2]));
        let mut i = idx + 1;
        while i < len {
            if backslash_escape && bytes[i] == b'\\' {
                i = (i + 2).min(len);
            } else if bytes[i] == b'\'' {
                if i + 1 < len && bytes[i + 1] == b'\'' {
                    i += 2;
                } else {
                    return Some(i + 1);
                }
            } else {
                i += 1;
            }
        }
        return Some(len);
    }
    if bytes[idx] == b'"' {
        let mut i = idx + 1;
        while i < len {
            if bytes[i] == b'"' {
                if i + 1 < len && bytes[i + 1] == b'"' {
                    i += 2;
                } else {
                    return Some(i + 1);
                }
            } else {
                i += 1;
            }
        }
        return Some(len);
    }
    if let Some(tag_end) = dollar_quote_tag_end(bytes, idx) {
        let tag = &bytes[idx..tag_end];
        let mut i = tag_end;
        while i + tag.len() <= len {
            if &bytes[i..i + tag.len()] == tag {
                return Some(i + tag.len());
            }
            i += 1;
        }
        return Some(len);
    }
    None
}

fn is_disallowed_leading_keyword(word: &[u8]) -> bool {
    word.eq_ignore_ascii_case(b"SET")
        || word.eq_ignore_ascii_case(b"RESET")
        || word.eq_ignore_ascii_case(b"LISTEN")
        || word.eq_ignore_ascii_case(b"UNLISTEN")
        || word.eq_ignore_ascii_case(b"PREPARE")
        || word.eq_ignore_ascii_case(b"DEALLOCATE")
        || word.eq_ignore_ascii_case(b"DISCARD")
        || word.eq_ignore_ascii_case(b"NOTIFY")
        || word.eq_ignore_ascii_case(b"BEGIN")
}

fn has_disallowed_sql_structure(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut idx = skip_sql_space_and_comments(bytes, 0);

    if idx < len && is_ident_byte(bytes[idx]) {
        let word_start = idx;
        while idx < len && is_ident_byte(bytes[idx]) {
            idx += 1;
        }
        let first_word = &bytes[word_start..idx];
        if is_disallowed_leading_keyword(first_word) {
            return true;
        }
        if first_word.eq_ignore_ascii_case(b"START") {
            let next_start = skip_sql_space_and_comments(bytes, idx);
            let mut next_end = next_start;
            while next_end < len && is_ident_byte(bytes[next_end]) {
                next_end += 1;
            }
            if bytes[next_start..next_end].eq_ignore_ascii_case(b"TRANSACTION") {
                return true;
            }
        }
    } else if idx < len && bytes[idx] == b';' {
        let after = skip_sql_space_and_comments(bytes, idx + 1);
        if after < len {
            return true;
        }
    }

    let mut scan = 0usize;
    while scan < len {
        if let Some(next) = skip_quoted_or_comment(bytes, scan) {
            scan = next;
            continue;
        }
        if bytes[scan] == b';' {
            let after = skip_sql_space_and_comments(bytes, scan + 1);
            if after < len {
                return true;
            }
            scan = after;
            continue;
        }
        scan += 1;
    }

    false
}

pub(crate) fn is_clean_oneshot_tag(command_tag: &str) -> bool {
    let verb = command_tag.split_whitespace().next().unwrap_or("");
    verb.eq_ignore_ascii_case("SELECT")
        || verb.eq_ignore_ascii_case("INSERT")
        || verb.eq_ignore_ascii_case("UPDATE")
        || verb.eq_ignore_ascii_case("DELETE")
        || verb.eq_ignore_ascii_case("MERGE")
        || verb.eq_ignore_ascii_case("VALUES")
        || verb.eq_ignore_ascii_case("SHOW")
        || verb.eq_ignore_ascii_case("EXPLAIN")
}

pub(crate) fn is_clean_oneshot_sql(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    if contains_ascii_icase(bytes, b"set_config")
        || contains_ascii_icase(bytes, b"pg_advisory_")
        || contains_ascii_icase(bytes, b"advisory")
        || contains_ascii_icase(bytes, b"temp")
        || contains_ascii_icase(bytes, b"unlogged")
    {
        return false;
    }
    !has_disallowed_sql_structure(sql)
}

#[cfg(test)]
pub(crate) fn is_clean_oneshot_query(sql: &str, command_tag: &str) -> bool {
    is_clean_oneshot_tag(command_tag) && is_clean_oneshot_sql(sql)
}

fn check_connection_idle_alive(conn: &mut PostgresConnection) -> bool {
    if conn.is_closed() || conn.exchange_state != ExchangeState::Idle {
        return false;
    }
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut probe = [0u8; 1];
    let mut read_buf = ReadBuf::new(&mut probe);
    match Pin::new(&mut conn.stream).poll_read(&mut cx, &mut read_buf) {
        Poll::Pending => true,
        Poll::Ready(Ok(())) => {
            if read_buf.filled().is_empty() {
                conn.mark_closed();
                false
            } else {
                conn.read_buf.extend_from_slice(read_buf.filled());
                true
            }
        }
        Poll::Ready(Err(_)) => {
            conn.mark_closed();
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RawPostgresOptions;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + body.len());
        out.push(tag);
        out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn auth_ok_and_ready() -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&frame(b'R', &0i32.to_be_bytes()));
        out.extend_from_slice(&frame(b'S', b"client_encoding\0UTF8\0"));
        out.extend_from_slice(&frame(b'S', b"DateStyle\0ISO, MDY\0"));
        out.extend_from_slice(&frame(b'S', b"TimeZone\0UTC\0"));
        out.extend_from_slice(&frame(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
        out.extend_from_slice(&frame(b'Z', b"I"));
        out
    }

    async fn serve_mock_backend(listener: TcpListener) {
        while let Ok((mut sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut len_buf = [0u8; 4];
                if sock.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let len = i32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; len - 4];
                if sock.read_exact(&mut body).await.is_err() {
                    return;
                }
                if sock.write_all(&auth_ok_and_ready()).await.is_err() {
                    return;
                }
                loop {
                    let mut hdr = [0u8; 5];
                    if sock.read_exact(&mut hdr).await.is_err() {
                        break;
                    }
                    let tag = hdr[0];
                    let flen = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                    let mut fbody = vec![0u8; flen - 4];
                    if sock.read_exact(&mut fbody).await.is_err() {
                        break;
                    }
                    if tag == b'X' {
                        break;
                    }
                    if tag == b'Q' {
                        let mut resp = Vec::new();
                        resp.extend_from_slice(&frame(b'C', b"DISCARD ALL\0"));
                        resp.extend_from_slice(&frame(b'Z', b"I"));
                        let _ = sock.write_all(&resp).await;
                    }
                }
            });
        }
    }

    #[tokio::test]
    async fn poisoned_pool_lock_recovers_for_checkout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(serve_mock_backend(listener));

        let mut raw = RawPostgresOptions::new("127.0.0.1", "postgres", "appdb");
        raw.port = i64::from(port);
        raw.sslmode = "disable".to_string();
        let cfg = PostgresConfig::validate(raw).unwrap();
        let opts = PostgresPoolOptions {
            min_size: 1,
            max_size: 1,
            acquire_timeout: Duration::from_secs(2),
            reset_timeout: Duration::from_secs(2),
            close_timeout: Duration::from_secs(2),
            ..Default::default()
        };

        let pool = PostgresPool::new(cfg, opts).unwrap();
        let initial = pool.acquire().await.unwrap();
        initial.release().await.unwrap();
        assert_eq!(pool.stats().idle, 1);

        let poison_pool = Arc::clone(&pool);
        let join = std::thread::spawn(move || {
            let _guard = poison_pool.lock_inner();
            panic!("simulated panic while holding PostgresPool lock");
        })
        .join();
        assert!(join.is_err());
        assert!(pool.inner.is_poisoned());

        assert_eq!(pool.stats().idle, 1);
        let lease = pool.acquire().await.unwrap();
        assert_eq!(pool.stats().borrowed, 1);
        lease.release().await.unwrap();
        assert_eq!(pool.stats().idle, 1);

        pool.close(Duration::from_secs(2)).await.unwrap();
        server.abort();
    }

    #[derive(Default)]
    struct CancelServerState {
        next_pid: i32,
        cancel_packets: Vec<(i32, i32)>,
        slow_waiters: std::collections::HashMap<i32, Arc<Notify>>,
    }

    fn auth_ok_for_pid(pid: i32, secret: i32) -> Vec<u8> {
        let mut key_body = Vec::with_capacity(8);
        key_body.extend_from_slice(&pid.to_be_bytes());
        key_body.extend_from_slice(&secret.to_be_bytes());
        let mut out = Vec::new();
        out.extend_from_slice(&frame(b'R', &0i32.to_be_bytes()));
        out.extend_from_slice(&frame(b'S', b"client_encoding\0UTF8\0"));
        out.extend_from_slice(&frame(b'S', b"DateStyle\0ISO, MDY\0"));
        out.extend_from_slice(&frame(b'S', b"TimeZone\0UTC\0"));
        out.extend_from_slice(&frame(b'K', &key_body));
        out.extend_from_slice(&frame(b'Z', b"I"));
        out
    }

    fn pid_extended_response(pid: i32, warm: bool) -> Vec<u8> {
        let mut col = Vec::new();
        col.extend_from_slice(&1i16.to_be_bytes());
        col.extend_from_slice(b"pid\0");
        col.extend_from_slice(&0i32.to_be_bytes());
        col.extend_from_slice(&0i16.to_be_bytes());
        col.extend_from_slice(&23i32.to_be_bytes());
        col.extend_from_slice(&4i16.to_be_bytes());
        col.extend_from_slice(&(-1i32).to_be_bytes());
        col.extend_from_slice(&i16::from(warm).to_be_bytes());

        let mut out = Vec::new();
        if warm {
            let mut row = Vec::new();
            row.extend_from_slice(&1i16.to_be_bytes());
            row.extend_from_slice(&4i32.to_be_bytes());
            row.extend_from_slice(&pid.to_be_bytes());
            out.extend_from_slice(&frame(b'2', b""));
            out.extend_from_slice(&frame(b'D', &row));
            out.extend_from_slice(&frame(b'C', b"SELECT 1\0"));
            out.extend_from_slice(&frame(b'Z', b"I"));
        } else {
            let pid_str = pid.to_string();
            let pid_bytes = pid_str.as_bytes();
            let mut row = Vec::new();
            row.extend_from_slice(&1i16.to_be_bytes());
            row.extend_from_slice(&(pid_bytes.len() as i32).to_be_bytes());
            row.extend_from_slice(pid_bytes);
            out.extend_from_slice(&frame(b'1', b""));
            out.extend_from_slice(&frame(b't', &0i16.to_be_bytes()));
            out.extend_from_slice(&frame(b'T', &col));
            out.extend_from_slice(&frame(b'2', b""));
            out.extend_from_slice(&frame(b'T', &col));
            out.extend_from_slice(&frame(b'D', &row));
            out.extend_from_slice(&frame(b'C', b"SELECT 1\0"));
            out.extend_from_slice(&frame(b'3', b""));
            out.extend_from_slice(&frame(b'Z', b"I"));
        }
        out
    }

    fn cancel_error_57014() -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&frame(
            b'E',
            b"SERROR\0VERROR\0C57014\0Mcanceling statement due to user request\0\0",
        ));
        out.extend_from_slice(&frame(b'Z', b"I"));
        out
    }

    async fn serve_cancel_test_backend(
        listener: TcpListener,
        state: Arc<Mutex<CancelServerState>>,
        slow_started: Arc<Notify>,
        stall_on_cancel: bool,
    ) {
        while let Ok((mut sock, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            let slow_started = Arc::clone(&slow_started);
            tokio::spawn(async move {
                let mut len_buf = [0u8; 4];
                if sock.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let len = i32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; len - 4];
                if sock.read_exact(&mut body).await.is_err() {
                    return;
                }
                if len >= 16
                    && i32::from_be_bytes([body[0], body[1], body[2], body[3]]) == 80_877_102
                {
                    let pid = i32::from_be_bytes([body[4], body[5], body[6], body[7]]);
                    let key = i32::from_be_bytes([body[8], body[9], body[10], body[11]]);
                    let waiter = {
                        let mut guard = state.lock().unwrap();
                        guard.cancel_packets.push((pid, key));
                        guard.slow_waiters.remove(&pid)
                    };
                    if let Some(notify) = waiter {
                        notify.notify_waiters();
                    }
                    return;
                }

                let (pid, secret) = {
                    let mut guard = state.lock().unwrap();
                    guard.next_pid += 1;
                    let pid = 100 + guard.next_pid;
                    (pid, 9000 + pid)
                };
                if sock.write_all(&auth_ok_for_pid(pid, secret)).await.is_err() {
                    return;
                }
                loop {
                    let mut group = Vec::new();
                    loop {
                        let mut hdr = [0u8; 5];
                        if sock.read_exact(&mut hdr).await.is_err() {
                            return;
                        }
                        let tag = hdr[0];
                        let flen = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                        let mut fbody = vec![0u8; flen - 4];
                        if sock.read_exact(&mut fbody).await.is_err() {
                            return;
                        }
                        group.push((tag, fbody));
                        if matches!(tag, b'S' | b'Q' | b'X') {
                            break;
                        }
                    }
                    let (last_tag, _) = group.last().unwrap();
                    if *last_tag == b'X' {
                        break;
                    }
                    if *last_tag == b'Q' {
                        let mut resp = Vec::new();
                        resp.extend_from_slice(&frame(b'C', b"DISCARD ALL\0"));
                        resp.extend_from_slice(&frame(b'Z', b"I"));
                        if sock.write_all(&resp).await.is_err() {
                            break;
                        }
                        continue;
                    }
                    let has_sleep = group.iter().any(|(tag, fbody)| {
                        *tag == b'P' && fbody.windows(8).any(|w| w == b"pg_sleep")
                    });
                    if has_sleep {
                        let wait = Arc::new(Notify::new());
                        let notified = wait.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        {
                            let mut guard = state.lock().unwrap();
                            guard.slow_waiters.insert(pid, Arc::clone(&wait));
                        }
                        slow_started.notify_waiters();
                        let _ = tokio::time::timeout(Duration::from_secs(3), notified).await;
                        if stall_on_cancel {
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            break;
                        }
                        if sock.write_all(&cancel_error_57014()).await.is_err() {
                            break;
                        }
                    } else {
                        let warm = !group.iter().any(|(tag, _)| *tag == b'P');
                        if sock
                            .write_all(&pid_extended_response(pid, warm))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            });
        }
    }

    #[tokio::test]
    async fn query_oneshot_cancel_sends_cancel_request_and_reuses_backend_pid() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(CancelServerState::default()));
        let slow_started = Arc::new(Notify::new());
        let server = tokio::spawn(serve_cancel_test_backend(
            listener,
            Arc::clone(&state),
            Arc::clone(&slow_started),
            false,
        ));

        let mut raw = RawPostgresOptions::new("127.0.0.1", "postgres", "appdb");
        raw.port = i64::from(port);
        raw.sslmode = "disable".to_string();
        let cfg = PostgresConfig::validate(raw).unwrap();
        let opts = PostgresPoolOptions {
            min_size: 0,
            max_size: 1,
            acquire_timeout: Duration::from_secs(2),
            reset_timeout: Duration::from_secs(1),
            close_timeout: Duration::from_secs(2),
            ..Default::default()
        };
        let pool = PostgresPool::new(cfg, opts).unwrap();

        let first = pool
            .query_oneshot(
                "SELECT pg_backend_pid() AS pid",
                &[],
                None,
                crate::session::CommandBudget::untimed(),
            )
            .await
            .unwrap();
        assert_eq!(first.rows[0][0], crate::result::PgValue::Int4(101));

        for expected_cancels in [1usize, 2usize] {
            let token = Arc::new(OneshotCancelToken::new());
            let pool_q = Arc::clone(&pool);
            let token_q = Arc::clone(&token);
            let notified = slow_started.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let q_task = tokio::spawn(async move {
                pool_q
                    .query_oneshot_cancellable(
                        "SELECT pg_sleep(10)",
                        &[],
                        None,
                        crate::session::CommandBudget::untimed(),
                        Some(&token_q),
                    )
                    .await
            });
            notified.await;
            token.cancel();
            let err = q_task.await.unwrap().unwrap_err();
            assert_eq!(err.sqlstate(), Some("57014"));
            assert_eq!(pool.stats().retired, 0);
            assert_eq!(pool.stats().idle, 1);
            assert_eq!(state.lock().unwrap().cancel_packets.len(), expected_cancels);
            assert_eq!(state.lock().unwrap().cancel_packets[0], (101, 9101));
        }

        let reused = pool
            .query_oneshot(
                "SELECT pg_backend_pid() AS pid",
                &[],
                None,
                crate::session::CommandBudget::untimed(),
            )
            .await
            .unwrap();
        assert_eq!(reused.rows[0][0], crate::result::PgValue::Int4(101));

        let pre_token = OneshotCancelToken::new();
        pre_token.cancel();
        let pre_res = pool
            .query_oneshot_cancellable(
                "SELECT pg_backend_pid() AS pid",
                &[],
                None,
                crate::session::CommandBudget::untimed(),
                Some(&pre_token),
            )
            .await
            .unwrap();
        assert!(pre_res.is_none());
        assert_eq!(state.lock().unwrap().cancel_packets.len(), 2);

        pool.close(Duration::from_secs(2)).await.unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn query_oneshot_cancel_drain_timeout_retires_socket_and_restores_capacity() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(CancelServerState::default()));
        let slow_started = Arc::new(Notify::new());
        let server = tokio::spawn(serve_cancel_test_backend(
            listener,
            Arc::clone(&state),
            Arc::clone(&slow_started),
            true,
        ));

        let mut raw = RawPostgresOptions::new("127.0.0.1", "postgres", "appdb");
        raw.port = i64::from(port);
        raw.sslmode = "disable".to_string();
        let cfg = PostgresConfig::validate(raw).unwrap();
        let opts = PostgresPoolOptions {
            min_size: 0,
            max_size: 1,
            acquire_timeout: Duration::from_secs(2),
            reset_timeout: Duration::from_millis(80),
            close_timeout: Duration::from_secs(2),
            ..Default::default()
        };
        let pool = PostgresPool::new(cfg, opts).unwrap();

        let first = pool
            .query_oneshot(
                "SELECT pg_backend_pid() AS pid",
                &[],
                None,
                crate::session::CommandBudget::untimed(),
            )
            .await
            .unwrap();
        assert_eq!(first.rows[0][0], crate::result::PgValue::Int4(101));

        let token = Arc::new(OneshotCancelToken::new());
        let pool_q = Arc::clone(&pool);
        let token_q = Arc::clone(&token);
        let notified = slow_started.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let q_task = tokio::spawn(async move {
            pool_q
                .query_oneshot_cancellable(
                    "SELECT pg_sleep(10)",
                    &[],
                    None,
                    crate::session::CommandBudget::untimed(),
                    Some(&token_q),
                )
                .await
        });
        notified.await;
        token.cancel();
        let err = q_task.await.unwrap().unwrap_err();
        assert!(matches!(err, PostgresError::Operational(_)), "{err:?}");
        assert_eq!(state.lock().unwrap().cancel_packets, vec![(101, 9101)]);
        assert_eq!(pool.stats().retired, 1);
        assert_eq!(pool.stats().idle, 0);

        let replacement = pool
            .query_oneshot(
                "SELECT pg_backend_pid() AS pid",
                &[],
                None,
                crate::session::CommandBudget::untimed(),
            )
            .await
            .unwrap();
        assert_eq!(replacement.rows[0][0], crate::result::PgValue::Int4(102));

        pool.close(Duration::from_secs(2)).await.unwrap();
        server.abort();
    }

    #[test]
    fn clean_oneshot_query_rejects_session_mutators_and_multi_statement_sql() {
        for (sql, tag, expected_clean) in [
            ("SELECT 1", "SELECT 1", true),
            ("SELECT 1;", "SELECT 1", true),
            ("SELECT ';' FROM t", "SELECT 1", true),
            ("SELECT 1 -- ; SET a = 1\n", "SELECT 1", true),
            ("SELECT 1 /* ; SET a = 1 */", "SELECT 1", true),
            ("SELECT /* outer /* ; */ */ 1", "SELECT 1", true),
            ("SELECT $q$;$q$", "SELECT 1", true),
            ("SELECT $$a;b$$", "SELECT 1", true),
            ("SELECT E'\\';'", "SELECT 1", true),
            ("SELECT 'a'';b'", "SELECT 1", true),
            ("SELECT \"a;b\" FROM t", "SELECT 1", true),
            ("UPDATE t SET v = 1", "UPDATE 2", true),
            (
                "INSERT INTO t VALUES (1) ON CONFLICT DO UPDATE SET v = 1",
                "INSERT 0 1",
                true,
            ),
            ("SELECT * FROM settings", "SELECT 1", true),
            ("SELECT begin_at FROM events", "SELECT 1", true),
            ("SELECT 1; SELECT 2", "SELECT 1", false),
            ("SELECT 1; SET search_path = public", "SELECT 1", false),
            ("SELECT 1;;", "SELECT 1", false),
            ("; SELECT 1", "SELECT 1", false),
            ("SELECT 1; /* c */ SELECT 2", "SELECT 1", false),
            ("SET application_name = 'x'", "SELECT 1", false),
            ("  /* c */ SET TimeZone = 'UTC'", "SELECT 1", false),
            ("RESET ALL", "SELECT 1", false),
            ("LISTEN events", "SELECT 1", false),
            ("UNLISTEN *", "SELECT 1", false),
            ("PREPARE p AS SELECT 1", "SELECT 1", false),
            ("DEALLOCATE p", "SELECT 1", false),
            ("DISCARD ALL", "SELECT 1", false),
            ("NOTIFY events, 'hi'", "SELECT 1", false),
            ("BEGIN", "SELECT 1", false),
            ("BEGIN;", "SELECT 1", false),
            ("START TRANSACTION", "SELECT 1", false),
            ("START\n/* c */ TRANSACTION", "SELECT 1", false),
            ("SELECT set_config('app.x', '1', false)", "SELECT 1", false),
            ("SELECT pg_advisory_lock(1)", "SELECT 1", false),
            ("SELECT advisory_fn()", "SELECT 1", false),
            ("CREATE TEMP TABLE t (id int)", "SELECT 1", false),
            ("CREATE UNLOGGED TABLE t (id int)", "SELECT 1", false),
        ] {
            assert_eq!(
                is_clean_oneshot_query(sql, tag),
                expected_clean,
                "unexpected cleanliness for `{sql}` ({tag})"
            );
        }
    }

    #[tokio::test]
    async fn query_oneshot_resets_pool_on_session_mutators_notifications_and_param_status() {
        #[derive(Default)]
        struct ResetTrackState {
            discard_count: usize,
            next_pid: i32,
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(ResetTrackState::default()));
        let state_srv = Arc::clone(&state);
        let server = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let state_conn = Arc::clone(&state_srv);
                tokio::spawn(async move {
                    let mut len_buf = [0u8; 4];
                    if sock.read_exact(&mut len_buf).await.is_err() {
                        return;
                    }
                    let len = i32::from_be_bytes(len_buf) as usize;
                    let mut body = vec![0u8; len - 4];
                    if sock.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    let pid = {
                        let mut guard = state_conn.lock().unwrap();
                        guard.next_pid += 1;
                        500 + guard.next_pid
                    };
                    if sock
                        .write_all(&auth_ok_for_pid(pid, 9500 + pid))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    loop {
                        let mut group = Vec::new();
                        loop {
                            let mut hdr = [0u8; 5];
                            if sock.read_exact(&mut hdr).await.is_err() {
                                return;
                            }
                            let tag = hdr[0];
                            let flen =
                                i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                            let mut fbody = vec![0u8; flen - 4];
                            if sock.read_exact(&mut fbody).await.is_err() {
                                return;
                            }
                            group.push((tag, fbody));
                            if matches!(tag, b'S' | b'Q' | b'X') {
                                break;
                            }
                        }
                        let (last_tag, last_body) = group.last().unwrap();
                        if *last_tag == b'X' {
                            break;
                        }
                        if *last_tag == b'Q' {
                            let q_sql = String::from_utf8_lossy(last_body);
                            if q_sql.contains("DISCARD ALL") {
                                state_conn.lock().unwrap().discard_count += 1;
                            }
                            let mut resp = Vec::new();
                            resp.extend_from_slice(&frame(b'C', b"DISCARD ALL\0"));
                            resp.extend_from_slice(&frame(b'Z', b"I"));
                            if sock.write_all(&resp).await.is_err() {
                                break;
                            }
                            continue;
                        }
                        let parse_sql = group
                            .iter()
                            .find(|(tag, _)| *tag == b'P')
                            .and_then(|(_, fbody)| {
                                let after_stmt = fbody.iter().position(|&b| b == 0)? + 1;
                                let sql_end = fbody[after_stmt..].iter().position(|&b| b == 0)?;
                                Some(
                                    String::from_utf8_lossy(
                                        &fbody[after_stmt..after_stmt + sql_end],
                                    )
                                    .into_owned(),
                                )
                            })
                            .unwrap_or_default();
                        let warm = !group.iter().any(|(tag, _)| *tag == b'P');
                        let mut resp = Vec::new();
                        if parse_sql == "SELECT 1 AS emit_notify" {
                            let mut nbody = Vec::new();
                            nbody.extend_from_slice(&pid.to_be_bytes());
                            nbody.extend_from_slice(b"events\0payload\0");
                            resp.extend_from_slice(&frame(b'A', &nbody));
                        } else if parse_sql == "SELECT 1 AS emit_param_status" {
                            resp.extend_from_slice(&frame(b'S', b"TimeZone\0America/New_York\0"));
                        }
                        resp.extend_from_slice(&pid_extended_response(pid, warm));
                        if sock.write_all(&resp).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mut raw = RawPostgresOptions::new("127.0.0.1", "postgres", "appdb");
        raw.port = i64::from(port);
        raw.sslmode = "disable".to_string();
        let cfg = PostgresConfig::validate(raw).unwrap();
        let opts = PostgresPoolOptions {
            min_size: 0,
            max_size: 1,
            acquire_timeout: Duration::from_secs(2),
            reset_timeout: Duration::from_secs(2),
            close_timeout: Duration::from_secs(2),
            ..Default::default()
        };
        let pool = PostgresPool::new(cfg, opts).unwrap();

        pool.query_oneshot(
            "SELECT 1",
            &[],
            None,
            crate::session::CommandBudget::untimed(),
        )
        .await
        .unwrap();
        assert_eq!(state.lock().unwrap().discard_count, 0);

        for (idx, mutating_sql) in [
            "SET application_name = 'x'",
            "LISTEN events",
            "PREPARE p AS SELECT 1",
            "SELECT 1; SELECT 2",
            "SELECT 1 AS emit_notify",
            "SELECT 1 AS emit_param_status",
        ]
        .into_iter()
        .enumerate()
        {
            pool.query_oneshot(
                mutating_sql,
                &[],
                None,
                crate::session::CommandBudget::untimed(),
            )
            .await
            .unwrap();
            assert_eq!(
                state.lock().unwrap().discard_count,
                idx + 1,
                "expected DISCARD ALL for `{mutating_sql}`"
            );
        }

        pool.close(Duration::from_secs(2)).await.unwrap();
        server.abort();
    }
}
