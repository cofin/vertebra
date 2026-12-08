//! Bounded asynchronous connection pool (`Db2PoolCore`) and auto-returning pooled handle
//! (`PooledDb2Connection`) with poison-safe `std::sync::Mutex` accounting.

use std::collections::VecDeque;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use vertebra_db::py_async::db_runtime_handle;
use vertebra_db::py_cursor::lock_state;

use crate::config::Db2ClientConfig;
use crate::connection::Db2Connection;
use crate::errors::Db2Error;
use crate::secrets::Db2StagedSecrets;

/// Validated connection pool sizing and timeout settings.
#[derive(Clone, Debug)]
pub struct Db2PoolSettings {
    pub min_size: u32,
    pub max_size: u32,
    pub acquire_timeout: Duration,
    pub statement_cache_capacity: usize,
}

impl Db2PoolSettings {
    /// Derive [`Db2PoolSettings`] from a validated [`Db2ClientConfig`].
    pub fn from_config(cfg: &Db2ClientConfig) -> Self {
        Self {
            min_size: cfg.pool_min_size,
            max_size: cfg.pool_max_size,
            acquire_timeout: Duration::from_millis(cfg.connect_timeout_ms),
            statement_cache_capacity: cfg.statement_cache_capacity,
        }
    }
}

/// Snapshot of connection pool occupancy and lifecycle metrics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolMetrics {
    pub min_size: u32,
    pub max_size: u32,
    pub total_size: u32,
    pub idle_size: u32,
    pub borrowed_size: u32,
    pub closed: bool,
}

/// Pluggable async connection opener enabling deterministic unit tests without a live Db2 server.
pub trait Db2Opener: Send + Sync + 'static {
    fn open(&self) -> impl Future<Output = Result<Db2Connection, Db2Error>> + Send;
}

trait DynDb2Opener: Send + Sync {
    fn open_boxed(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Db2Connection, Db2Error>> + Send + '_>>;
}

impl<T: Db2Opener> DynDb2Opener for T {
    fn open_boxed(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Db2Connection, Db2Error>> + Send + '_>> {
        Box::pin(self.open())
    }
}

struct DefaultDb2Opener {
    config: Arc<Db2ClientConfig>,
    secrets: Arc<Db2StagedSecrets>,
}

impl Db2Opener for DefaultDb2Opener {
    fn open(&self) -> impl Future<Output = Result<Db2Connection, Db2Error>> + Send {
        let config = Arc::clone(&self.config);
        let secrets = Arc::clone(&self.secrets);
        async move { Db2Connection::open(config, secrets).await }
    }
}

struct PoolState {
    idle: VecDeque<Db2Connection>,
    borrowed: u32,
    opening: u32,
    closed: bool,
}

struct PoolInner {
    state: Mutex<PoolState>,
    notify: Notify,
    settings: Db2PoolSettings,
    config: Arc<Db2ClientConfig>,
    opener: Box<dyn DynDb2Opener>,
    secrets: Arc<Db2StagedSecrets>,
}

struct OpeningSlotGuard {
    inner: Arc<PoolInner>,
    armed: bool,
}

impl Drop for OpeningSlotGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut state = lock_state(&self.inner.state);
            state.opening = state.opening.saturating_sub(1);
            drop(state);
            self.inner.notify.notify_one();
        }
    }
}

/// Thread-safe, bounded Db2 connection pool holding staged secrets for its full lifetime.
#[derive(Clone)]
pub struct Db2PoolCore {
    inner: Arc<PoolInner>,
}

impl Db2PoolCore {
    /// Validate `config`, stage secret files once, and construct a [`Db2PoolCore`].
    pub fn new(config: Db2ClientConfig, mut settings: Db2PoolSettings) -> Result<Self, Db2Error> {
        let validated = config.validate()?;
        if settings.max_size == 0 {
            return Err(Db2Error::config("pool max_size must be >= 1"));
        }
        if validated.pool_max_size < settings.max_size {
            settings.max_size = validated.pool_max_size;
        }
        if settings.min_size > settings.max_size {
            settings.min_size = settings.max_size;
        }
        let secrets = Db2StagedSecrets::stage(&validated)?;
        let cfg_arc = Arc::new(validated);
        let opener = DefaultDb2Opener {
            config: Arc::clone(&cfg_arc),
            secrets: Arc::clone(&secrets),
        };
        Self::from_parts(cfg_arc, secrets, settings, Box::new(opener))
    }

    /// Construct a [`Db2PoolCore`] with a custom [`Db2Opener`] (used by tests).
    pub fn with_opener<O: Db2Opener>(
        config: Db2ClientConfig,
        mut settings: Db2PoolSettings,
        opener: O,
    ) -> Result<Self, Db2Error> {
        let validated = config.validate()?;
        if settings.max_size == 0 {
            return Err(Db2Error::config("pool max_size must be >= 1"));
        }
        if validated.pool_max_size < settings.max_size {
            settings.max_size = validated.pool_max_size;
        }
        if settings.min_size > settings.max_size {
            settings.min_size = settings.max_size;
        }
        let secrets = Db2StagedSecrets::stage(&validated)?;
        let cfg_arc = Arc::new(validated);
        Self::from_parts(cfg_arc, secrets, settings, Box::new(opener))
    }

    fn from_parts(
        config: Arc<Db2ClientConfig>,
        secrets: Arc<Db2StagedSecrets>,
        settings: Db2PoolSettings,
        opener: Box<dyn DynDb2Opener>,
    ) -> Result<Self, Db2Error> {
        if settings.acquire_timeout.is_zero() {
            return Err(Db2Error::config("pool acquire_timeout must be > 0"));
        }
        Ok(Self {
            inner: Arc::new(PoolInner {
                state: Mutex::new(PoolState {
                    idle: VecDeque::with_capacity(settings.max_size as usize),
                    borrowed: 0,
                    opening: 0,
                    closed: false,
                }),
                notify: Notify::new(),
                settings,
                config,
                opener,
                secrets,
            }),
        })
    }

    /// Return the validated client configuration backing this pool.
    pub fn config(&self) -> &Arc<Db2ClientConfig> {
        &self.inner.config
    }

    /// Return the staged secrets kept alive for the lifetime of this pool.
    pub fn secrets(&self) -> &Arc<Db2StagedSecrets> {
        &self.inner.secrets
    }

    /// Acquire a pooled connection, reusing a healthy idle session, opening a new session under
    /// `max_size`, or waiting up to `acquire_timeout`.
    pub async fn acquire(&self) -> Result<PooledDb2Connection, Db2Error> {
        let deadline = Instant::now() + self.inner.settings.acquire_timeout;

        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            enum AcquireAction {
                Reuse(Box<Db2Connection>),
                OpenNew,
                Wait,
                Closed,
            }

            let action = {
                let mut state = lock_state(&self.inner.state);
                if state.closed {
                    AcquireAction::Closed
                } else {
                    let mut reusable = None;
                    while let Some(candidate) = state.idle.pop_front() {
                        if candidate.broken || candidate.is_upstream_closed() {
                            candidate.cancel.mark_closed();
                            drop(candidate);
                        } else {
                            reusable = Some(candidate);
                            break;
                        }
                    }

                    if let Some(conn) = reusable {
                        state.borrowed = state.borrowed.saturating_add(1);
                        AcquireAction::Reuse(Box::new(conn))
                    } else {
                        let active = (state.idle.len() as u32)
                            .saturating_add(state.borrowed)
                            .saturating_add(state.opening);
                        if active < self.inner.settings.max_size {
                            state.opening = state.opening.saturating_add(1);
                            AcquireAction::OpenNew
                        } else {
                            AcquireAction::Wait
                        }
                    }
                }
            };

            match action {
                AcquireAction::Closed => return Err(Db2Error::config("pool is closed")),
                AcquireAction::Reuse(conn) => {
                    return Ok(PooledDb2Connection {
                        conn: Some(*conn),
                        inner: Arc::clone(&self.inner),
                    });
                }
                AcquireAction::OpenNew => {
                    let mut guard = OpeningSlotGuard {
                        inner: Arc::clone(&self.inner),
                        armed: true,
                    };
                    let opened = self.inner.opener.open_boxed().await;
                    let closed_conn: Option<Db2Connection> = {
                        let mut state = lock_state(&self.inner.state);
                        state.opening = state.opening.saturating_sub(1);
                        guard.armed = false;
                        match opened {
                            Ok(conn) => {
                                if state.closed {
                                    Some(conn)
                                } else {
                                    state.borrowed = state.borrowed.saturating_add(1);
                                    return Ok(PooledDb2Connection {
                                        conn: Some(conn),
                                        inner: Arc::clone(&self.inner),
                                    });
                                }
                            }
                            Err(err) => {
                                drop(state);
                                self.inner.notify.notify_one();
                                return Err(err);
                            }
                        }
                    };
                    if let Some(mut conn) = closed_conn {
                        self.inner.notify.notify_waiters();
                        let _ = conn.close().await;
                        return Err(Db2Error::config("pool is closed"));
                    }
                }
                AcquireAction::Wait => {
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(Db2Error::pool_exhausted(format!(
                            "Db2 connection pool exhausted after {:?}",
                            self.inner.settings.acquire_timeout
                        )));
                    }
                    let remaining = deadline.saturating_duration_since(now);
                    if tokio::time::timeout(remaining, notified).await.is_err() {
                        return Err(Db2Error::pool_exhausted(format!(
                            "Db2 connection pool exhausted after {:?}",
                            self.inner.settings.acquire_timeout
                        )));
                    }
                }
            }
        }
    }

    /// Return a point-in-time snapshot of pool occupancy counters.
    pub fn metrics(&self) -> PoolMetrics {
        let state = lock_state(&self.inner.state);
        let idle_size = state.idle.len() as u32;
        let borrowed_size = state.borrowed;
        PoolMetrics {
            min_size: self.inner.settings.min_size,
            max_size: self.inner.settings.max_size,
            total_size: idle_size.saturating_add(borrowed_size),
            idle_size,
            borrowed_size,
            closed: state.closed,
        }
    }

    /// Close the pool, wake all waiters, and close all currently idle connections.
    pub async fn close(&self) {
        let idle: Vec<Db2Connection> = {
            let mut state = lock_state(&self.inner.state);
            state.closed = true;
            state.idle.drain(..).collect()
        };
        self.inner.notify.notify_waiters();
        for mut conn in idle {
            let _ = conn.close().await;
        }
    }
}

async fn rollback_and_return(inner: Arc<PoolInner>, mut conn: Db2Connection) {
    let keep = if conn.broken || conn.is_upstream_closed() {
        false
    } else if conn.in_transaction {
        conn.rollback().await.is_ok() && !conn.broken && !conn.is_upstream_closed()
    } else {
        true
    };

    let should_close = {
        let mut state = lock_state(&inner.state);
        state.borrowed = state.borrowed.saturating_sub(1);
        if keep && !state.closed {
            state.idle.push_back(conn);
            drop(state);
            inner.notify.notify_one();
            return;
        }
        true
    };

    inner.notify.notify_one();
    if should_close {
        let _ = conn.close().await;
    }
}

/// Borrowed connection lease from [`Db2PoolCore`].
///
/// Derefs to [`Db2Connection`] and automatically returns the connection (or discards it if broken
/// or if the pool is closed) on [`Drop`].
pub struct PooledDb2Connection {
    conn: Option<Db2Connection>,
    inner: Arc<PoolInner>,
}

impl PooledDb2Connection {
    /// Mark the borrowed connection broken so returning or dropping it immediately discards the
    /// transport and frees the pool slot.
    pub fn mark_broken(&mut self) {
        if let Some(ref mut conn) = self.conn {
            conn.broken = true;
        }
    }

    /// Explicitly return this connection to the pool asynchronously (rolling back any open
    /// transaction before re-enqueuing).
    pub async fn return_to_pool(mut self) {
        if let Some(conn) = self.conn.take() {
            rollback_and_return(Arc::clone(&self.inner), conn).await;
        }
    }
}

impl Deref for PooledDb2Connection {
    type Target = Db2Connection;

    fn deref(&self) -> &Self::Target {
        self.conn
            .as_ref()
            .expect("PooledDb2Connection accessed after return")
    }
}

impl DerefMut for PooledDb2Connection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn
            .as_mut()
            .expect("PooledDb2Connection accessed after return")
    }
}

impl Drop for PooledDb2Connection {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take() else {
            return;
        };

        let mut state = lock_state(&self.inner.state);
        if conn.broken || conn.is_upstream_closed() || state.closed {
            state.borrowed = state.borrowed.saturating_sub(1);
            drop(state);
            conn.cancel.mark_closed();
            self.inner.notify.notify_one();
            return;
        }

        if !conn.in_transaction {
            state.borrowed = state.borrowed.saturating_sub(1);
            state.idle.push_back(conn);
            drop(state);
            self.inner.notify.notify_one();
            return;
        }

        drop(state);
        let inner = Arc::clone(&self.inner);
        db_runtime_handle().spawn(async move {
            rollback_and_return(inner, conn).await;
        });
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use justybase_db2::replay::{ReplayFixture, connect_replay, spawn_replay_server};

    use super::*;

    pub(crate) struct ReplayOpener {
        pub config: Arc<Db2ClientConfig>,
        pub secrets: Arc<Db2StagedSecrets>,
        pub opens: Arc<AtomicUsize>,
    }

    impl Db2Opener for ReplayOpener {
        fn open(&self) -> impl Future<Output = Result<Db2Connection, Db2Error>> + Send {
            let config = Arc::clone(&self.config);
            let secrets = Arc::clone(&self.secrets);
            let opens = Arc::clone(&self.opens);
            async move {
                opens.fetch_add(1, Ordering::SeqCst);
                let (port, _handle) = spawn_replay_server(ReplayFixture::Wide, 4, 4096).await;
                let session = connect_replay(port).await;
                Ok(Db2Connection::from_upstream_for_test(
                    config, secrets, session,
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::test_support::ReplayOpener;
    use super::*;
    use crate::config::parse_db2_dsn;
    use crate::errors::Db2ErrorKind;

    fn make_test_pool(max_size: u32, acquire_timeout: Duration) -> (Db2PoolCore, Arc<AtomicUsize>) {
        let cfg = parse_db2_dsn("db2://db2inst1:password@127.0.0.1:50000/TESTDB").expect("parse");
        let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");
        let opens = Arc::new(AtomicUsize::new(0));
        let opener = ReplayOpener {
            config: Arc::new(cfg.clone()),
            secrets,
            opens: Arc::clone(&opens),
        };
        let settings = Db2PoolSettings {
            min_size: 0,
            max_size,
            acquire_timeout,
            statement_cache_capacity: 16,
        };
        let pool = Db2PoolCore::with_opener(cfg, settings, opener).expect("create pool");
        (pool, opens)
    }

    #[tokio::test]
    async fn test_pool_exhaustion_timeout_returns_pool_exhausted() {
        let (pool, _opens) = make_test_pool(1, Duration::from_millis(60));
        let conn1 = pool.acquire().await.expect("first acquire");
        let err = match pool.acquire().await {
            Ok(_) => panic!("second acquire should time out"),
            Err(err) => err,
        };
        assert_eq!(err.kind, Db2ErrorKind::PoolExhausted);
        assert!(err.is_transient);
        drop(conn1);
        let conn2 = pool.acquire().await.expect("acquire after return");
        drop(conn2);
        pool.close().await;
    }

    #[tokio::test]
    async fn test_pool_close_wakes_waiters_and_drops_idle() {
        let (pool, _opens) = make_test_pool(1, Duration::from_secs(5));
        let conn = pool.acquire().await.expect("acquire");
        let pool_waiter = pool.clone();
        let waiter = tokio::spawn(async move { pool_waiter.acquire().await });
        tokio::time::sleep(Duration::from_millis(25)).await;

        pool.close().await;
        let waiter_err = match waiter.await.expect("join") {
            Ok(_) => panic!("closed pool waiter must fail"),
            Err(err) => err,
        };
        assert_eq!(waiter_err.kind, Db2ErrorKind::Interface);
        assert!(waiter_err.message.contains("closed"));

        drop(conn);
        let metrics = pool.metrics();
        assert!(metrics.closed);
        assert_eq!(metrics.idle_size, 0);
        assert_eq!(metrics.borrowed_size, 0);
    }

    #[tokio::test]
    async fn test_broken_connection_discarded_and_capacity_recovered() {
        let (pool, opens) = make_test_pool(1, Duration::from_millis(200));
        let mut conn = pool.acquire().await.expect("acquire 1");
        assert_eq!(opens.load(Ordering::SeqCst), 1);
        conn.mark_broken();
        drop(conn);

        let after_drop = pool.metrics();
        assert_eq!(after_drop.idle_size, 0);
        assert_eq!(after_drop.borrowed_size, 0);
        assert_eq!(after_drop.total_size, 0);

        let conn2 = pool.acquire().await.expect("acquire replacement");
        assert_eq!(opens.load(Ordering::SeqCst), 2);
        drop(conn2);
        pool.close().await;
    }

    #[tokio::test]
    async fn test_metrics_track_idle_and_borrowed() {
        let (pool, opens) = make_test_pool(2, Duration::from_millis(200));
        let m0 = pool.metrics();
        assert_eq!(
            (m0.total_size, m0.idle_size, m0.borrowed_size, m0.closed),
            (0, 0, 0, false)
        );

        let c1 = pool.acquire().await.expect("c1");
        let m1 = pool.metrics();
        assert_eq!((m1.total_size, m1.idle_size, m1.borrowed_size), (1, 0, 1));

        let c2 = pool.acquire().await.expect("c2");
        let m2 = pool.metrics();
        assert_eq!((m2.total_size, m2.idle_size, m2.borrowed_size), (2, 0, 2));

        drop(c1);
        let m3 = pool.metrics();
        assert_eq!((m3.total_size, m3.idle_size, m3.borrowed_size), (2, 1, 1));

        let c3 = pool.acquire().await.expect("reuse c1");
        assert_eq!(opens.load(Ordering::SeqCst), 2);
        drop(c3);
        drop(c2);
        let m4 = pool.metrics();
        assert_eq!((m4.total_size, m4.idle_size, m4.borrowed_size), (2, 2, 0));

        pool.close().await;
        let m5 = pool.metrics();
        assert_eq!(
            (m5.total_size, m5.idle_size, m5.borrowed_size, m5.closed),
            (0, 0, 0, true)
        );
    }
}
