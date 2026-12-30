//! Per-connection DuckDB worker slot with lock-free monotonic timestamps and cancellation state.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use duckdb::{Connection, InterruptHandle};

use crate::errors::DuckDBClientError;
use crate::inner::CancelFlag;

static MONOTONIC_ANCHOR: LazyLock<Instant> = LazyLock::new(Instant::now);

#[inline]
fn instant_to_anchor_nanos(now: Instant) -> u64 {
    let elapsed = now.saturating_duration_since(*MONOTONIC_ANCHOR);
    u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
}

pub(crate) struct WorkerSlot {
    pub(crate) conn: Mutex<Option<Connection>>,
    pub(crate) interrupt_handle: Mutex<Arc<InterruptHandle>>,
    pub(crate) observed_epoch: AtomicU64,
    pub(crate) busy: AtomicBool,
    pub(crate) active_checkouts: AtomicUsize,
    active_cancel: Mutex<Option<Arc<CancelFlag>>>,
    pool_closed: Arc<AtomicBool>,
    pool_cancel_epoch: Arc<AtomicU64>,
    created_at_ns: AtomicU64,
    last_used_at_ns: AtomicU64,
}

impl WorkerSlot {
    pub(crate) fn spawn(
        conn: Connection,
        pool_closed: Arc<AtomicBool>,
        pool_cancel_epoch: Arc<AtomicU64>,
    ) -> Self {
        let now_ns = instant_to_anchor_nanos(Instant::now());
        let interrupt_handle = conn.interrupt_handle();
        Self {
            conn: Mutex::new(Some(conn)),
            interrupt_handle: Mutex::new(interrupt_handle),
            observed_epoch: AtomicU64::new(0),
            busy: AtomicBool::new(false),
            active_checkouts: AtomicUsize::new(0),
            active_cancel: Mutex::new(None),
            pool_closed,
            pool_cancel_epoch,
            created_at_ns: AtomicU64::new(now_ns),
            last_used_at_ns: AtomicU64::new(now_ns),
        }
    }

    #[inline]
    pub(crate) fn touch_last_used(&self, now: Instant) {
        self.last_used_at_ns
            .store(instant_to_anchor_nanos(now), Ordering::Release);
    }

    #[inline]
    pub(crate) fn reset_timestamps(&self, now: Instant) {
        let now_ns = instant_to_anchor_nanos(now);
        self.created_at_ns.store(now_ns, Ordering::Release);
        self.last_used_at_ns.store(now_ns, Ordering::Release);
    }

    #[inline]
    pub(crate) fn age_exceeded(&self, now: Instant, max_age: Duration) -> bool {
        let now_ns = instant_to_anchor_nanos(now);
        let created_ns = self.created_at_ns.load(Ordering::Acquire);
        let max_ns = u64::try_from(max_age.as_nanos()).unwrap_or(u64::MAX);
        now_ns.saturating_sub(created_ns) >= max_ns
    }

    #[inline]
    pub(crate) fn idle_exceeded(&self, now: Instant, max_idle: Duration) -> bool {
        let now_ns = instant_to_anchor_nanos(now);
        let last_used_ns = self.last_used_at_ns.load(Ordering::Acquire);
        let max_ns = u64::try_from(max_idle.as_nanos()).unwrap_or(u64::MAX);
        now_ns.saturating_sub(last_used_ns) >= max_ns
    }

    pub(crate) fn interrupt_now(&self) {
        let handle = Arc::clone(
            &self
                .interrupt_handle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        handle.interrupt();
    }

    pub(crate) fn interrupt_active(&self) {
        let active = self
            .active_cancel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(flag) = active.as_ref() {
            flag.store(true, Ordering::Release);
        }
        drop(active);
        self.interrupt_now();
    }

    pub(crate) fn interrupt_if_matching(&self, cancel_flag: &Arc<CancelFlag>) -> bool {
        let active = self
            .active_cancel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let matches = active
            .as_ref()
            .is_some_and(|flag| Arc::ptr_eq(flag, cancel_flag));
        drop(active);
        if matches {
            self.interrupt_now();
        }
        matches
    }

    fn clear_active_cancel(&self, cancel_flag: &Arc<CancelFlag>) {
        let mut active = self
            .active_cancel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if active
            .as_ref()
            .is_some_and(|cur| Arc::ptr_eq(cur, cancel_flag))
        {
            *active = None;
        }
    }

    pub(crate) fn execute<T, F>(
        &self,
        cancel_flag: &Arc<CancelFlag>,
        schema_epoch: &AtomicU64,
        invalidates: bool,
        f: F,
    ) -> Result<T, DuckDBClientError>
    where
        F: FnOnce(&mut Connection) -> Result<T, DuckDBClientError>,
    {
        if self.pool_closed.load(Ordering::Acquire) {
            return Err(DuckDBClientError::Operational(
                "DuckDB worker connection is closed".to_string(),
            ));
        }
        if cancel_flag.load(Ordering::Acquire)
            || self.pool_cancel_epoch.load(Ordering::Acquire) != cancel_flag.epoch()
        {
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB query cancelled before execution".to_string(),
            ));
        }
        let mut conn_guard = self
            .conn
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.pool_closed.load(Ordering::Acquire) {
            return Err(DuckDBClientError::Operational(
                "DuckDB worker connection is closed".to_string(),
            ));
        }
        let Some(conn) = conn_guard.as_mut() else {
            return Err(DuckDBClientError::Operational(
                "DuckDB worker connection is closed".to_string(),
            ));
        };
        {
            let mut active = self
                .active_cancel
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if cancel_flag.load(Ordering::Acquire)
                || self.pool_cancel_epoch.load(Ordering::Acquire) != cancel_flag.epoch()
            {
                return Err(DuckDBClientError::QueryTimeout(
                    "DuckDB query interrupted".into(),
                ));
            }
            *active = Some(Arc::clone(cancel_flag));
        }
        let epoch = schema_epoch.load(Ordering::Acquire);
        if epoch != self.observed_epoch.load(Ordering::Relaxed) {
            conn.flush_prepared_statement_cache();
            self.observed_epoch.store(epoch, Ordering::Relaxed);
        }
        self.busy.store(true, Ordering::Release);
        let outcome = f(conn);
        if invalidates {
            schema_epoch.fetch_add(1, Ordering::Release);
        }
        self.clear_active_cancel(cancel_flag);
        self.busy.store(false, Ordering::Release);
        if outcome.is_err()
            && (cancel_flag.load(Ordering::Acquire)
                || self.pool_cancel_epoch.load(Ordering::Acquire) != cancel_flag.epoch())
        {
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB query interrupted".to_string(),
            ));
        }
        outcome
    }

    pub(crate) fn shutdown(&self) {
        self.interrupt_now();
        let _ = self
            .conn
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
    }
}
